package network

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
)

func TestExplicitPoliciesNeverProbeLANOrFallBackToIt(t *testing.T) {
	calls := 0
	peer := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		w.Write([]byte(`{"nodeId":"aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee","epoch":1}`))
	}))
	defer peer.Close()
	pin := sha256.Sum256(peer.Certificate().Raw)
	route := Route{URL: peer.URL, Pin: hex.EncodeToString(pin[:]), NodeID: "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee", Epoch: 1}
	if c, err := ConnectEasyTier(context.Background(), route, route.NodeID, "nn_fixture", nil); err == nil {
		c.Close()
		t.Fatal("EasyTier used LAN")
	}
	if c, err := ConnectFRP(context.Background(), route, route.NodeID, "nn_fixture", nil); err == nil {
		c.Close()
		t.Fatal("FRP used LAN")
	}
	if calls != 0 {
		t.Fatalf("policy probed forbidden LAN %d times", calls)
	}
}

func TestFRPPolicyStartsWithFRPAndRecordsSkippedProbes(t *testing.T) {
	const node = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
	reject := errors.New("stop before launching visitor")
	route := Route{
		URL: "https://192.168.1.2:8443", Pin: hex.EncodeToString(make([]byte, sha256.Size)),
		NodeID: node, Epoch: 1, Overlay: true, Tunnel: &Tunnel{},
		DirectDial: func(context.Context, string, string) (net.Conn, error) {
			t.Error("FRP-only policy tried a LAN connection")
			return nil, reject
		},
	}
	count := 0
	_, err := ConnectFRP(context.Background(), route, node, "fixture", func(evidence *Fallback) error {
		count++
		for i, path := range []string{"direct", "easytier"} {
			if len(evidence.Events) != 2 || evidence.Events[i].Stage != path || evidence.Events[i].Code != "policy_skipped" {
				t.Fatalf("unexpected FRP attempt evidence: %+v", evidence.Events)
			}
		}
		return reject
	})
	if !errors.Is(err, reject) || count != 1 {
		t.Fatalf("FRP start: count=%d, error=%v", count, err)
	}
}

func TestAutomaticPolicyUsesVerifiedLANWithoutOverlayOrFRP(t *testing.T) {
	var probes atomic.Int32
	const node = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
	peer := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/peer/ready" {
			t.Errorf("unexpected peer probe: %s %s", r.Method, r.URL.Path)
		}
		probes.Add(1)
		_, _ = w.Write([]byte(`{"nodeId":"` + node + `","epoch":1}`))
	}))
	defer peer.Close()
	pin := sha256.Sum256(peer.Certificate().Raw)
	route := Route{URL: peer.URL, Pin: hex.EncodeToString(pin[:]), NodeID: node, Epoch: 1}
	connection, err := Connect(context.Background(), route, node, "fixture", nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer connection.Close()
	if connection.Path() != "direct" || probes.Load() != 1 {
		t.Fatalf("path=%s probes=%d", connection.Path(), probes.Load())
	}
	route.Epoch++
	if wrong, err := Connect(context.Background(), route, node, "fixture", nil, nil); err == nil {
		wrong.Close()
		t.Fatal("direct selection accepted stale epoch")
	}
}

func TestConnectLANUsesOnlyPinnedPeerAtCurrentEpoch(t *testing.T) {
	const node = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
	var probes atomic.Int32
	peer := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/peer/ready" || r.Header.Get("Authorization") != "" {
			t.Errorf("unexpected readiness request: %s %s", r.Method, r.URL.Path)
		}
		probes.Add(1)
		_, _ = w.Write([]byte(`{"nodeId":"` + node + `","epoch":2}`))
	}))
	defer peer.Close()
	pin := sha256.Sum256(peer.Certificate().Raw)
	route := Route{URL: peer.URL, Pin: hex.EncodeToString(pin[:]), NodeID: node, Epoch: 2}
	if connection, err := ConnectLAN(context.Background(), route); err == nil {
		connection.Close()
		t.Fatal("LAN used an endpoint without a caller dial policy")
	}
	if probes.Load() != 0 {
		t.Fatal("LAN probed before checking the caller dial policy")
	}
	route.DirectDial = (&net.Dialer{}).DialContext
	connection, err := ConnectLAN(context.Background(), route)
	if err != nil {
		t.Fatal(err)
	}
	connection.Close()
	if connection.Path() != "direct" || connection.URL() != route.URL || probes.Load() != 1 {
		t.Fatalf("path=%s URL=%s probes=%d", connection.Path(), connection.URL(), probes.Load())
	}
	route.Epoch--
	if connection, err := ConnectLAN(context.Background(), route); err == nil {
		connection.Close()
		t.Fatal("LAN accepted a stale epoch")
	}
	if probes.Load() != 2 {
		t.Fatalf("stale epoch caused %d requests in total, want 2", probes.Load())
	}
	route.Pin = hex.EncodeToString(make([]byte, sha256.Size))
	if connection, err := ConnectLAN(context.Background(), route); err == nil {
		connection.Close()
		t.Fatal("LAN accepted a mismatched certificate")
	}
	if probes.Load() != 2 {
		t.Fatal("LAN sent an HTTP request before checking the certificate")
	}
}
