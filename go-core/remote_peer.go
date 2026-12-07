package main

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	peernet "github.com/newnoa/newnoa-maas/go-server/network"
)

const (
	remoteWakePath           = "/peer/agent/wake"
	remoteWakeTimeout        = 18 * time.Second
	remoteWakeOverlayTimeout = 12 * time.Second
)

type remoteWakeBinding struct {
	account, host, epoch, operation string
}

func validRemoteWake(secret string, binding remoteWakeBinding, proof string, now time.Time) bool {
	when, digest, ok := strings.Cut(proof, ".")
	if !ok || len(when) > 11 || len(digest) != 64 {
		return false
	}
	issued, err := strconv.ParseInt(when, 10, 64)
	if err != nil || issued > now.Unix() || now.Unix()-issued >= 30 {
		return false
	}
	key := sha256.Sum256([]byte(secret))
	mac := hmac.New(sha256.New, key[:])
	_, _ = mac.Write([]byte(strings.Join([]string{
		"newnoa-remote-wake/v1", binding.account, binding.host, binding.epoch, binding.operation, when,
	}, "\n")))
	return hmac.Equal([]byte(hex.EncodeToString(mac.Sum(nil))), []byte(digest))
}

func (c *core) runRemotePeerListener(ctx context.Context, m *remoteManager, session string, wake chan<- struct{}) {
	m.mu.Lock()
	active := m.enabled && !m.closed && m.session == session
	m.mu.Unlock()
	if !active || dockerRuntime() || c.publicStateless {
		return
	}
	certificate, pin, err := peerCertificate()
	if err != nil {
		return
	}
	listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp4", "0.0.0.0:0")
	if err != nil {
		return
	}
	defer listener.Close()
	server := &http.Server{
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodPost || r.URL.RequestURI() != remoteWakePath ||
				r.ContentLength != 0 || len(r.TransferEncoding) != 0 || r.Header.Get("Authorization") != "" {
				http.NotFound(w, r)
				return
			}
			operation := r.Header.Get("X-NewNoa-Operation")
			m.mu.Lock()
			binding := remoteWakeBinding{m.owner, m.hostID, m.epoch, operation}
			active := m.enabled && !m.closed && m.session == session
			secret := m.secret
			m.mu.Unlock()
			if !active || !nodePattern.MatchString(operation) ||
				!validRemoteWake(secret, binding, r.Header.Get("X-NewNoa-Wake"), time.Now()) {
				http.Error(w, "Remote wake authorization required", http.StatusUnauthorized)
				return
			}
			select {
			case wake <- struct{}{}:
			default:
			}
			w.WriteHeader(http.StatusNoContent)
		}),
		ReadHeaderTimeout: 2 * time.Second, ReadTimeout: 3 * time.Second,
		IdleTimeout: 5 * time.Second, MaxHeaderBytes: 4096,
	}
	stop := context.AfterFunc(ctx, func() { _ = server.Close() })
	defer stop()
	defer server.Close()
	go func() {
		_ = server.Serve(tls.NewListener(listener, &tls.Config{
			MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{certificate},
		}))
	}()
	port := listener.Addr().(*net.TCPAddr).Port
	body := map[string]any{"certificateSha256": pin, "overlay": true}
	if address := net.ParseIP(peerLANAddress()); address != nil && address.IsPrivate() && !address.IsLoopback() {
		body["url"] = "https://" + net.JoinHostPort(address.String(), strconv.Itoa(port))
	}
	endpoint := "/me/remote-hosts/" + m.hostID + "/peer"
	var registration struct {
		overlayEnrollment
		Hostname string `json:"hostname"`
	}
	if err := c.remoteHTTP(ctx, http.MethodPost, endpoint+"/register", session, m, body, &registration); err != nil {
		return
	}
	if registration.AuthKey != "" {
		overlay, err := startOverlayProvider(ctx, registration.overlayEnrollment, registration.Hostname, port)
		if err == nil {
			defer overlay.Close()
			if err := c.remoteHTTP(ctx, http.MethodPost, endpoint+"/ready", session, m,
				map[string]string{"endpoint": overlay.Endpoint()}, nil); err != nil {
				overlay.Close()
			}
		}
	}
	<-ctx.Done()
}

type remotePeerTarget struct {
	Available bool   `json:"available"`
	HostID    string `json:"hostId"`
	HostEpoch string `json:"hostEpoch"`
	URL       string `json:"url"`
	Pin       string `json:"certificateSha256"`
	Endpoint  string `json:"tailscaleEndpoint"`
	Proof     string `json:"proof"`
	overlayEnrollment
}

func localRemotePeerURL(value string) bool {
	address, err := url.Parse(value)
	if err != nil || address.Scheme != "https" || address.User != nil ||
		address.RawQuery != "" || address.Fragment != "" || address.Path != "" {
		return false
	}
	peer := net.ParseIP(address.Hostname())
	if peer == nil || peer.To4() == nil || !peer.IsPrivate() {
		return false
	}
	interfaces, err := net.InterfaceAddrs()
	if err != nil {
		return false
	}
	for _, address := range interfaces {
		if network, ok := address.(*net.IPNet); ok && network.IP.IsPrivate() && network.Contains(peer) {
			return true
		}
	}
	return false
}

func (c *core) wakeRemotePeer(ctx context.Context, session, host, operation, epoch string, wakeOverlay func(context.Context, peernet.OverlayEnrollment, string, string, string, string) error) string {
	path := "/me/remote-hosts/" + host + "/peer/target/" + operation
	requestTarget := func(overlay bool) (remotePeerTarget, bool) {
		var target remotePeerTarget
		err := c.remoteHTTP(ctx, http.MethodPost, path, session, nil, map[string]bool{"overlay": overlay}, &target)
		return target, err == nil && target.Available && target.HostID == host && target.HostEpoch == epoch
	}
	target, ok := requestTarget(false)
	if !ok {
		return "api"
	}
	if localRemotePeerURL(target.URL) {
		attempt, cancel := context.WithTimeout(ctx, 900*time.Millisecond)
		err := peernet.WakeRemotePeer(attempt, peerRoute{URL: target.URL, Pin: target.Pin}, operation, target.Proof)
		cancel()
		if err == nil {
			return "direct"
		}
	}
	target, ok = requestTarget(true)
	if !ok || target.Endpoint == "" || target.AuthKey == "" {
		return "api"
	}
	attempt, cancel := context.WithTimeout(ctx, remoteWakeOverlayTimeout)
	defer cancel()
	if wakeOverlay(attempt, target.overlayEnrollment, target.Endpoint, target.Pin, operation, target.Proof) == nil {
		return "tailscale"
	}
	return "api"
}
