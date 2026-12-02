package main

import (
	"context"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestPeerRegistrationCarriesTheListeningCertificate(t *testing.T) {
	n := &connector{ctx: context.Background(), nodeID: "fixture"}
	stop, pin, err := n.startPeer("127.0.0.1:0", "")
	if err != nil {
		t.Fatal(err)
	}
	defer stop()
	registrations := make(chan map[string]any, 1)
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var registration map[string]any
		if json.NewDecoder(r.Body).Decode(&registration) != nil {
			http.Error(w, "invalid registration", http.StatusBadRequest)
			return
		}
		registrations <- registration
		w.WriteHeader(http.StatusOK)
	}))
	defer api.Close()
	n.control, n.client = api.URL, api.Client()
	if err := n.publishPeer(2, peerNetworkState{url: n.peerURL}, false); err != nil {
		t.Fatal(err)
	}
	registration := <-registrations
	encoded, ok := registration["certificateDer"].(string)
	if !ok {
		t.Fatal("registration omitted the peer certificate")
	}
	certificate, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil {
		t.Fatal(err)
	}
	parsed, err := x509.ParseCertificate(certificate)
	if err != nil {
		t.Fatal(err)
	}
	if parsed.Issuer.CommonName == "" || parsed.Subject.CommonName != parsed.Issuer.CommonName {
		t.Fatal("peer certificate needs a non-empty issuer and matching self-signed subject for Java registration")
	}
	digest := sha256.Sum256(certificate)
	if registration["certificateSha256"] != pin || hex.EncodeToString(digest[:]) != pin {
		t.Fatal("registered certificate did not match the listening TLS identity")
	}
}

func TestProviderPeerPinAndReadiness(t *testing.T) {
	port, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := port.Addr().String()
	port.Close()
	n := &connector{ctx: context.Background(), nodeID: "fixture", epoch: 2, state: "online", purpose: "serving"}
	stop, pin, err := n.startPeer(address, "https://"+address)
	if err != nil {
		t.Fatal(err)
	}
	defer stop()
	transport, err := peerTransport(peerRoute{URL: "https://" + address, Pin: pin})
	if err != nil {
		t.Fatal(err)
	}
	defer transport.CloseIdleConnections()
	client := &http.Client{Transport: transport}
	response, err := client.Get("https://" + address + "/peer/ready")
	if err != nil {
		t.Fatal(err)
	}
	var ready peerRoute
	json.NewDecoder(response.Body).Decode(&ready)
	response.Body.Close()
	if response.StatusCode != 200 || ready.Epoch != 2 || ready.NodeID != "fixture" {
		t.Fatalf("readiness %+v", ready)
	}
	n.mu.Lock()
	n.stopping = true
	n.mu.Unlock()
	response, err = client.Get("https://" + address + "/peer/ready")
	if err != nil {
		t.Fatal(err)
	}
	response.Body.Close()
	if response.StatusCode != 503 {
		t.Fatal("draining peer advertised ready")
	}
}

func TestProviderPeerLeavesNoEndpointOnInvalidAdvertisement(t *testing.T) {
	n := &connector{}
	stop, pin, err := n.startPeer("127.0.0.1:0", "http://127.0.0.1:45678")
	if stop != nil {
		stop()
	}
	if err == nil || stop != nil || pin != "" || n.peerURL != "" || n.peerCertificateDER != "" {
		t.Fatal("invalid advertisement populated a peer endpoint")
	}
}

func TestProviderPeerAutoAddressAndEphemeralSecret(t *testing.T) {
	n := &connector{ctx: context.Background(), nodeID: "fixture", epoch: 3, state: "online", purpose: "serving"}
	stop, pin, err := n.startPeer("127.0.0.1:0", "")
	if err != nil {
		t.Fatal(err)
	}
	defer stop()
	if n.peerURL == "" || n.peerAddress == "" || len(n.tunnelSecret) != 64 || n.peerPin != pin {
		t.Fatal("automatic peer endpoint or secret missing")
	}
	firstSecret := n.tunnelSecret
	transport, err := peerTransport(peerRoute{URL: n.peerURL, Pin: pin})
	if err != nil {
		t.Fatal(err)
	}
	defer transport.CloseIdleConnections()
	response, err := (&http.Client{Transport: transport}).Get(n.peerURL + "/peer/ready")
	if err != nil {
		t.Fatal(err)
	}
	response.Body.Close()
	if response.StatusCode != 200 {
		t.Fatal(response.StatusCode)
	}
	other := &connector{ctx: context.Background()}
	stopOther, _, err := other.startPeer("127.0.0.1:0", "")
	if err != nil {
		t.Fatal(err)
	}
	defer stopOther()
	if other.tunnelSecret == firstSecret || other.peerPin == pin {
		t.Fatal("peer process identity reused")
	}
}

func TestPhonePeerAdvertisementFollowsLocalNetwork(t *testing.T) {
	file := filepath.Join(t.TempDir(), "lan-address")
	n := &connector{peerLANFile: file, peerAddress: "[::]:15923"}
	for _, value := range []struct {
		address, host string
		cellular      bool
	}{
		{"", "127.0.0.1", false},
		{"192.168.77.31", "192.168.77.31", false},
		{"cellular", "127.0.0.1", true},
		{"172.16.200.1", "172.16.200.1", false},
		{"8.8.8.8", "127.0.0.1", false},
		{"example.local", "127.0.0.1", false},
		{"", "127.0.0.1", false},
	} {
		if err := os.WriteFile(file, []byte(value.address), 0600); err != nil {
			t.Fatal(err)
		}
		want := peerNetworkState{url: "https://" + value.host + ":15923", cellular: value.cellular}
		if got := n.currentPeerNetwork(); got != want {
			t.Errorf("address %q: got %+v, want %+v", value.address, got, want)
		}
	}
}

func TestProviderPeerDrainBeforeTunnelStop(t *testing.T) {
	started, release, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
	n := &connector{server: &http.Server{}, stopPeer: func() { close(started); <-release }}
	go func() { n.finishStop(); close(done) }()
	select {
	case <-started:
	case <-done:
		t.Fatal("connector drain returned without draining peer listener")
	case <-time.After(time.Second):
		t.Fatal("peer drain not started")
	}
	select {
	case <-done:
		t.Fatal("FRP can stop while peer request is draining")
	default:
	}
	close(release)
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("peer drain did not finish")
	}
}
