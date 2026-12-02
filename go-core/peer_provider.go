package main

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"math/big"
	"net"
	"net/http"
	"net/netip"
	"os"
	"runtime"
	"strings"
	"time"
)

// A fresh key per process prevents a stale registered endpoint being reused by another process.
func (n *connector) startPeer(address, advertised string) (func(), string, error) {
	if address == "" {
		address = "0.0.0.0:0"
	}
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, "", err
	}
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 128))
	if err != nil {
		return nil, "", err
	}
	now := time.Now()
	template := &x509.Certificate{
		SerialNumber: serial,
		Subject:      pkix.Name{CommonName: "NEWNOA peer"},
		NotBefore:    now.Add(-time.Minute),
		NotAfter:     now.Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		return nil, "", err
	}
	digest := sha256.Sum256(der)
	pin := hex.EncodeToString(digest[:])
	listener, err := net.Listen("tcp", address)
	if err != nil {
		return nil, "", err
	}
	if advertised == "" {
		host, port, _ := net.SplitHostPort(listener.Addr().String())
		if ip := net.ParseIP(host); ip == nil || ip.IsUnspecified() {
			if runtime.GOOS == "android" {
				n.peerLANFile = os.Getenv("NEWNOA_ANDROID_LAN_IP_FILE")
				host, _ = phonePeerLANAddress(n.peerLANFile)
			} else {
				host = peerLANAddress()
			}
		}
		advertised = "https://" + net.JoinHostPort(host, port)
	}
	if _, err = peerTransport(peerRoute{URL: advertised, Pin: pin}); err != nil {
		listener.Close()
		return nil, "", err
	}
	n.peerURL, n.peerPin, n.peerAddress, n.tunnelSecret = advertised, pin, listener.Addr().String(), randomToken()
	n.peerCertificateDER = base64.StdEncoding.EncodeToString(der)
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == "GET" && r.URL.Path == "/peer/ready" && r.URL.RawQuery == "" {
			n.mu.Lock()
			online := !n.stopping && n.state == "online" && n.purpose == "serving"
			epoch := n.epoch
			n.mu.Unlock()
			if !online {
				http.Error(w, "peer unavailable", 503)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			json.NewEncoder(w).Encode(map[string]any{"nodeId": n.nodeID, "epoch": epoch})
			return
		}
		if r.URL.Path == "/peer/p2p" {
			n.mu.Lock()
			provider := n.overlay
			online := !n.stopping && n.state == "online"
			n.mu.Unlock()
			if !online || provider == nil {
				http.Error(w, "coordination unavailable", 503)
				return
			}
			provider.Handler().ServeHTTP(w, r)
			return
		}
		n.ServeHTTP(w, r)
	})
	server := &http.Server{Handler: handler, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 5 * time.Minute, IdleTimeout: 30 * time.Second, MaxHeaderBytes: 16384}
	secured := tls.NewListener(listener, &tls.Config{MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}}})
	go func() {
		if err := server.Serve(secured); err != nil && !errors.Is(err, http.ErrServerClosed) {
			n.recordFailure(err)
		}
	}()
	stop := func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		server.Shutdown(ctx)
		server.Close()
	}
	return stop, pin, nil
}

func (n *connector) publishPeer(epoch int64, state peerNetworkState, overlay bool) error {
	return n.call(n.ctx, "/connector/"+n.nodeID+"/peer", map[string]any{
		"epoch": epoch, "url": state.url, "certificateSha256": n.peerPin,
		"certificateDer": n.peerCertificateDER,
		"tunnelSecret":   n.tunnelSecret, "overlay": overlay, "cellular": state.cellular,
	}, nil)
}

type peerNetworkState struct {
	url      string
	cellular bool
}

func (n *connector) currentPeerNetwork() peerNetworkState {
	if n.peerLANFile == "" {
		return peerNetworkState{url: n.peerURL}
	}
	_, port, _ := net.SplitHostPort(n.peerAddress)
	host, cellular := phonePeerLANAddress(n.peerLANFile)
	return peerNetworkState{url: "https://" + net.JoinHostPort(host, port), cellular: cellular}
}

func phonePeerLANAddress(path string) (host string, cellular bool) {
	if path != "" {
		raw, err := os.ReadFile(path)
		if err == nil {
			value := strings.TrimSpace(string(raw))
			if value == "cellular" {
				return "127.0.0.1", true
			}
			if ip, err := netip.ParseAddr(value); err == nil && ip.Is4() && ip.IsPrivate() {
				return ip.String(), false
			}
		}
	}
	return "127.0.0.1", false
}

// Prefer an active private LAN interface; a loopback advertisement still permits FRP-only use.
func peerLANAddress() string {
	interfaces, _ := net.Interfaces()
	for _, iface := range interfaces {
		if iface.Flags&net.FlagUp == 0 || iface.Flags&net.FlagLoopback != 0 {
			continue
		}
		virtual := false
		for _, prefix := range []string{"docker", "br-", "veth", "virbr", "tun", "tap", "wg", "tailscale"} {
			if strings.HasPrefix(iface.Name, prefix) {
				virtual = true
				break
			}
		}
		if virtual {
			continue
		}
		addresses, _ := iface.Addrs()
		for _, address := range addresses {
			ip, _, err := net.ParseCIDR(address.String())
			if err == nil && ip.To4() != nil && ip.IsPrivate() {
				return ip.String()
			}
		}
	}
	return "127.0.0.1"
}
