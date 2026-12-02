package main

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strings"
	"sync/atomic"
	"testing"
)

func TestGatewayRejectsLANPeerEvenWhenItsPinAndEpochAreValid(t *testing.T) {
	for _, mode := range []string{"direct", "wrong-pin", "blocked-egress", "disconnect"} {
		t.Run(mode, func(t *testing.T) { testGatewayPeerBoundary(t, mode) })
	}
}
func TestGatewayPhonePeerLANDispatchAndNoReplay(t *testing.T) {
	for _, mode := range []string{"phone-direct", "phone-disconnect", "phone-wrong-pin", "phone-blocked-egress", "phone-cellular"} {
		t.Run(mode, func(t *testing.T) { testGatewayPeerBoundary(t, mode) })
	}
}

func testGatewayPeerBoundary(t *testing.T, mode string) {
	const node = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
	const model = "bbbbbbbb-bbbb-cccc-dddd-eeeeeeeeeeee"
	const owner = "owner-fixture"
	t.Setenv("NEWNOA_FRP_OWNER_ID", owner)
	var executions, reservations, finalized, readiness atomic.Int32
	phone := strings.HasPrefix(mode, "phone-")
	mode = strings.TrimPrefix(mode, "phone-")
	peer := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/peer/ready" {
			readiness.Add(1)
			io.WriteString(w, `{"nodeId":"`+node+`","epoch":2}`)
			return
		}
		executions.Add(1)
		if r.Header.Get("Authorization") != "" || r.Header.Get("X-Api-Key") != "" {
			t.Error("platform credentials reached provider Core")
		}
		if r.Header.Get("X-Newnoa-Gateway") != "gateway-fixture" || r.Header.Get("X-Newnoa-Permit") != "permit_fixture" || r.Header.Get("X-Newnoa-Epoch") != "2" {
			t.Error("missing gateway-bound execution fence")
		}
		var body map[string]any
		json.NewDecoder(r.Body).Decode(&body)
		if body["model"] != "upstream-fixture" {
			t.Error("model not rewritten once")
		}
		if mode == "disconnect" {
			connection, _, _ := w.(http.Hijacker).Hijack()
			connection.Close()
			return
		}
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, `{"choices":[{"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":2,"completion_tokens":1}}`)
	}))
	defer peer.Close()
	if phone {
		local, err := net.InterfaceAddrs()
		if err != nil {
			t.Fatal(err)
		}
		var l net.Listener
		for _, addr := range local {
			ip, err := netip.ParsePrefix(addr.String())
			if err != nil || !ip.Addr().Unmap().IsPrivate() {
				continue
			}
			l, err = net.Listen("tcp", net.JoinHostPort(ip.Addr().String(), "0"))
			if err == nil {
				break
			}
		}
		if l == nil {
			t.Skip("private LAN interface required for the gateway integration test")
		}
		peer.Listener.Close()
		peer.Listener = l
	}
	peer.StartTLS()
	digest := sha256.Sum256(peer.Certificate().Raw)
	if mode == "wrong-pin" {
		digest = [32]byte{}
	}
	control := meterFixtureServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer internal-fixture" {
			t.Error("control auth missing")
		}
		var body map[string]any
		json.NewDecoder(r.Body).Decode(&body)
		switch {
		case strings.HasSuffix(r.URL.Path, "/authorize"):
			json.NewEncoder(w).Encode(map[string]any{"model": "upstream-fixture", "ownerId": owner, "nodeId": node, "epoch": 2, "phonePeerTransport": phone && mode != "cellular", "peer": map[string]any{"available": true, "private": true, "url": peer.URL, "certificateSha256": hex.EncodeToString(digest[:]), "nodeId": node, "epoch": 2, "model": "upstream-fixture", "cellular": mode == "cellular"}})
		case strings.HasSuffix(r.URL.Path, "/dispatches"):
			reservations.Add(1)
			if body["nodeId"] != node || body["epoch"] != float64(2) || body["transportPath"] != "direct" {
				t.Error("reservation was not fenced to connected node/epoch")
			}
			json.NewEncoder(w).Encode(map[string]any{"requestId": "cccccccc-bbbb-cccc-dddd-eeeeeeeeeeee", "permit": "permit_fixture", "nodeId": node, "ownerId": owner, "epoch": 2, "model": "upstream-fixture"})
		case strings.HasSuffix(r.URL.Path, "/transport"):
			io.WriteString(w, `{}`)
		case strings.HasSuffix(r.URL.Path, "/finalize"):
			finalized.Add(1)
			body = meterFixtureSelectedEvidence(r, body)
			expected := "succeeded"
			if mode == "disconnect" {
				expected = "unknown"
			}
			if body["status"] != expected || (mode == "disconnect" && body["transportPath"] != nil) || (mode != "disconnect" && body["transportPath"] != "direct") || (mode != "disconnect" && body["inputTokens"] != float64(2)) {
				t.Errorf("incomplete shared evidence: %v", body)
			}
			io.WriteString(w, `{}`)
		default:
			t.Errorf("unexpected API call %s", r.URL.Path)
			w.WriteHeader(500)
		}
	}))
	defer control.Close()
	allow := []string{"127.0.0.1"}
	if phone {
		allow = []string{peer.Listener.Addr().String()}
	}
	if mode == "blocked-egress" {
		allow = nil
	}
	gateway := newGateway(control.URL, "internal-fixture", "gateway-fixture", allow)
	defer gateway.peers.Reset()
	request := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"model":"`+model+`","messages":[{"role":"user","content":"fixture"}],"stream":false,"max_tokens":16}`))
	request.Header.Set("X-Api-Key", "nn_"+strings.Repeat("k", 40))
	request.Header.Set("Authorization", "Bearer ses_client_login")
	request.Header.Set("Content-Type", "application/json")
	response := httptest.NewRecorder()
	gateway.ServeHTTP(response, request)
	expectedStatus, expectedCalls := 503, int32(0)
	if phone && mode == "direct" {
		expectedStatus, expectedCalls = 200, 1
	}
	if phone && mode == "disconnect" {
		expectedStatus, expectedCalls = 502, 1
	}
	if response.Code != expectedStatus || executions.Load() != expectedCalls || reservations.Load() != expectedCalls || finalized.Load() != expectedCalls {
		t.Fatalf("status=%d executions=%d reservations=%d finalized=%d body=%s", response.Code, executions.Load(), reservations.Load(), finalized.Load(), response.Body.String())
	}
	if expectedCalls > 0 && mode != "disconnect" && response.Header().Get("X-Newnoa-Path") != "direct" {
		t.Fatal("Core cannot record actual Server path")
	}
	if mode == "disconnect" && response.Header().Get("X-Newnoa-Path") != "" {
		t.Fatal("failed execution claimed a confirmed path")
	}
	if readiness.Load() != expectedCalls {
		t.Fatalf("unexpected LAN probes: %d", readiness.Load())
	}
}
