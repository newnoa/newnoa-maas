package main

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	peernet "github.com/newnoa/newnoa-maas/go-server/network"
)

func TestPublicPhoneInferenceAttemptsOverlayWithoutProbingGatewayLAN(t *testing.T) {
	const token = "fixture-public-control-token-at-least32chars"
	const model = "bbbbbbbb-bbbb-cccc-dddd-eeeeeeeeeeee"
	const node = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
	const key = "sk_fixture_consumer"
	t.Setenv("NEWNOA_ENV", "dev")
	t.Setenv("NEWNOA_FRP_OWNER_ID", "owner-fixture")
	lanCalls := make(chan struct{}, 1)
	lan := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		lanCalls <- struct{}{}
		http.Error(w, "public request reached gateway LAN", http.StatusTeapot)
	}))
	defer lan.Close()
	lanPin := sha256.Sum256(lan.Certificate().Raw)
	var paths []string
	control := meterFixtureServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Error(err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		paths = append(paths, r.URL.Path)
		switch r.URL.Path {
		case "/api/v1/internal/authorize":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"model": "phone-model", "deploymentId": model, "modelType": "llm",
				"nodeId": node, "ownerId": "owner-fixture", "epoch": 2, "revision": 4, "phonePeerTransport": true, "publicPeerGrant": "peer-fixture",
				"peer": map[string]any{"available": true, "private": true, "url": lan.URL,
					"certificateSha256": hex.EncodeToString(lanPin[:]), "nodeId": node, "epoch": 2,
					"tailscaleEndpoint": "100.64.0.2:18443", "tunnel": map[string]string{"serverAddr": "fixture"}},
			})
		case "/api/v1/internal/tailscale/enrollment":
			if body["publicProxy"] != true || body["secret"] != key || body["gatewayId"] != "gateway-fixture" || body["model"] != model {
				t.Errorf("overlay enrollment lost the public authorization binding: %v", body)
			}
			w.WriteHeader(http.StatusServiceUnavailable)
		case "/api/v1/internal/peer-fallbacks":
			evidence := body["evidence"].(map[string]any)
			events := evidence["events"].([]any)
			if len(events) != 2 || events[0].(map[string]any)["code"] != "policy_skipped" || events[1].(map[string]any)["code"] != "unavailable" {
				t.Errorf("expected LAN skipped and Tailscale attempted before FRP: %v", events)
			}
			w.WriteHeader(http.StatusServiceUnavailable)
		default:
			t.Errorf("unexpected control operation %s", r.URL.Path)
			w.WriteHeader(http.StatusBadRequest)
		}
	}))
	defer control.Close()
	g := newGateway(control.URL, token, "gateway-fixture", []string{"127.0.0.1"})
	body := `{"model":"` + model + `","messages":[{"role":"user","content":"hello"}]}`
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	req.RemoteAddr = "127.0.0.1:43210"
	req.Header.Set("Authorization", "Bearer "+key)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", "phone-model-public-fixture")
	digest := sha256.Sum256([]byte(body))
	proof, err := peernet.SignPublicCaller(token, g.id, req, hex.EncodeToString(digest[:]), "203.0.113.9", time.Now())
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set(peernet.PublicCallerProofHeader, proof)
	req.Header.Set(peernet.PublicCallerIPHeader, "203.0.113.9")
	response := httptest.NewRecorder()
	g.ServeHTTP(response, req)
	if len(lanCalls) != 0 {
		t.Fatal("public inference probed the gateway's LAN")
	}
	if len(paths) != 3 || !strings.HasSuffix(paths[0], "/authorize") || !strings.HasSuffix(paths[1], "/tailscale/enrollment") || !strings.HasSuffix(paths[2], "/peer-fallbacks") {
		t.Fatalf("unexpected public phone dispatch sequence: %v, status %d", paths, response.Code)
	}
}

func TestPhoneLANDiscoveryReturnsOnlyAuthorizedPeerDescriptor(t *testing.T) {
	const model = "bbbbbbbb-bbbb-cccc-dddd-eeeeeeeeeeee"
	const internal = "test-phone-lan-gateway-internal-token"
	const callerKey = "sk_fixture_consumer"
	t.Setenv("NEWNOA_ENV", "dev")
	calls := 0
	control := meterFixtureServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		if r.URL.Path != "/api/v1/internal/phone-lan/target" ||
			body["secret"] != callerKey || body["gatewayId"] != "gateway-fixture" ||
			body["model"] != model ||
			(body["session"] != "ses_fixture" && body["session"] != nil) {
			t.Errorf("unexpected internal route request: %s %v", r.URL.Path, body)
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"available": true, "url": "https://192.168.1.2:4444", "certificateSha256": strings.Repeat("a", 64),
			"certificateDer": "fixture-certificate",
			"nodeId":         model, "epoch": 2, "revision": 4, "permit": "unexpected-private-field",
			"tunnel": map[string]any{"secret": "unexpected-private-field"},
		})
	}))
	defer control.Close()
	gateway := newGateway(control.URL, internal, "gateway-fixture", nil)
	for _, specimen := range []struct {
		authorized bool
		public     bool
		path, body string
		want       int
	}{
		{false, false, "/v1/phone/lan", `{"model":"` + model + `"}`, 401},
		{true, false, "/v1/phone/lan?skip=1", `{"model":"` + model + `"}`, 400},
		{true, false, "/v1/phone/lan", `{"model":"` + model + `","extra":"x"}`, 400},
		{true, false, "/v1/phone/lan", `{"model":"` + model + `"}`, 200},
		{true, true, "/v1/phone/lan", `{"model":"` + model + `"}`, 200},
	} {
		request := httptest.NewRequest(http.MethodPost, specimen.path, strings.NewReader(specimen.body))
		if specimen.public {
			request.RemoteAddr = "127.0.0.1:1234"
			request.Header.Set("Authorization", "Bearer "+callerKey)
			request.Header.Set("Content-Type", "application/json")
			request.Header.Set("Idempotency-Key", "fixture")
			sum := sha256.Sum256([]byte(specimen.body))
			proof, err := peernet.SignPublicCaller(internal, "gateway-fixture", request, hex.EncodeToString(sum[:]), "203.0.113.9", time.Now())
			if err != nil {
				t.Fatal(err)
			}
			request.Header.Set(peernet.PublicCallerProofHeader, proof)
			request.Header.Set(peernet.PublicCallerIPHeader, "203.0.113.9")
		} else if specimen.authorized {
			request.Header.Set("Authorization", "Bearer ses_fixture")
			request.Header.Set("X-Api-Key", callerKey)
		}
		response := httptest.NewRecorder()
		gateway.ServeHTTP(response, request)
		if response.Code != specimen.want {
			t.Fatalf("status=%d want=%d body=%s", response.Code, specimen.want, response.Body.String())
		}
		if specimen.want == 200 && (response.Header().Get("Cache-Control") != "no-store" ||
			!strings.Contains(response.Body.String(), "https://192.168.1.2:4444") ||
			!strings.Contains(response.Body.String(), `"certificateDer":"fixture-certificate"`) ||
			strings.Contains(response.Body.String(), "unexpected-private-field")) {
			t.Fatalf("invalid descriptor: %s", response.Body.String())
		}
	}
	if calls != 2 {
		t.Fatal("unauthorized or invalid request reached control")
	}
}

func TestPhoneLANPreparationBindsNormalizedBodyAndSkipsGatewayForwarding(t *testing.T) {
	const model = "bbbbbbbb-bbbb-cccc-dddd-eeeeeeeeeeee"
	const node = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
	const requestID = "dddddddd-bbbb-cccc-dddd-eeeeeeeeeeee"
	const path = "/v1/chat/completions"
	const owner = "owner-fixture"
	pin := strings.Repeat("a", 64)
	t.Setenv("NEWNOA_FRP_OWNER_ID", owner)
	var reserved int
	var executionDigest string
	control := meterFixtureServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		switch r.URL.Path {
		case "/api/v1/internal/authorize":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"model": "phone-model", "deploymentId": model, "inferencePath": path, "nodeId": node,
				"ownerId": owner, "epoch": 2, "revision": 4, "phonePeerTransport": true,
				"peer": map[string]any{"available": true, "private": true, "url": "https://192.168.1.2:4444",
					"certificateSha256": pin, "nodeId": node, "epoch": 2},
			})
		case "/api/v1/internal/dispatches":
			reserved++
			if body["transportPath"] != "direct" || body["model"] != model || body["nodeId"] != node ||
				body["epoch"] != float64(2) || body["callerLanRevision"] != float64(4) ||
				body["callerLanPin"] != pin || body["idempotencyKey"] != "operation-fixture" {
				t.Errorf("incorrect permit binding: %v", body)
			}
			executionDigest, _ = body["executionDigest"].(string)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"requestId": requestID, "permit": "permit_test_lan_fixture", "nodeId": node,
				"epoch": 2, "revision": 4, "admissionStatus": "reserved", "membership": map[string]any{"applies": true},
				"apiKey": "must-not-leak",
			})
		default:
			t.Errorf("prepare tried to execute or finalize: %v", r.URL.Path)
			w.WriteHeader(http.StatusInternalServerError)
		}
	}))
	defer control.Close()
	gateway := newGateway(control.URL, "internal-fixture", "gateway-fixture", nil)
	for _, revision := range []int64{3, 4} {
		raw, err := json.Marshal(phoneLanPreparation{
			Model: model, NodeID: node, Epoch: 2, Pin: pin, Revision: revision, Path: path,
			Request: []byte(`{"model":"` + model + `","messages":[{"role":"user","content":"ok"}],"stream":true}`),
		})
		if err != nil {
			t.Fatal(err)
		}
		req := httptest.NewRequest(http.MethodPost, phoneLanPreparePath, strings.NewReader(string(raw)))
		req.Header.Set("Authorization", "Bearer ses_fixture")
		req.Header.Set("X-Api-Key", "sk_fixture_consumer")
		req.Header.Set("Idempotency-Key", "operation-fixture")
		response := httptest.NewRecorder()
		gateway.ServeHTTP(response, req)
		if revision == 3 {
			if response.Code != 204 || reserved != 0 {
				t.Fatalf("stale revision prepared execution: %d, %d", response.Code, reserved)
			}
			continue
		}
		var permit struct{ Request, Permit, RequestID string }
		if response.Code != 200 || reserved != 1 || json.Unmarshal(response.Body.Bytes(), &permit) != nil ||
			permit.RequestID != requestID || permit.Permit != "permit_test_lan_fixture" ||
			strings.Contains(response.Body.String(), "must-not-leak") || !strings.Contains(permit.Request, `"model":"phone-model"`) {
			t.Fatalf("incorrect prepare response: %d %s", response.Code, response.Body.String())
		}
		sum := sha256.Sum256([]byte("POST " + path + "\n" + permit.Request))
		if executionDigest != hex.EncodeToString(sum[:]) {
			t.Fatal("permit digest differs from issued wire content")
		}
	}
}

func TestPhoneLanPreparationKeepsAuthorizedModelAndProtocol(t *testing.T) {
	const model = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
	const node = "bbbbbbbb-cccc-dddd-eeee-ffffffffffff"
	for _, path := range []string{"/v1/chat/completions", "/v1/responses", "/v1/messages"} {
		t.Run(path, func(t *testing.T) {
			want := phoneLanPreparation{
				Model: model, NodeID: node, Epoch: 2, Revision: 3, Path: path,
				Pin: strings.Repeat("a", 64), Request: json.RawMessage(`{"model":"` + model + `"}`),
			}
			raw, err := json.Marshal(want)
			if err != nil {
				t.Fatal(err)
			}
			request := httptest.NewRequest(http.MethodPost, phoneLanPreparePath, nil)
			request.Header.Set("Idempotency-Key", "fixture-operation")
			got, err := parsePhoneLanPreparation(request, raw)
			if err != nil || got.Model != model || got.NodeID != node || got.Epoch != 2 ||
				got.Revision != 3 || got.Pin != want.Pin || got.Path != path ||
				string(got.Request) != string(want.Request) {
				t.Fatalf("preparation lost its binding: %+v, %v", got, err)
			}
		})
	}
}

func TestPhoneLanPreparationRejectsIncompleteOrMismatchedBinding(t *testing.T) {
	const model = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
	valid := phoneLanPreparation{
		Model: model, NodeID: "bbbbbbbb-cccc-dddd-eeee-ffffffffffff",
		Revision: 3, Epoch: 4, Path: "/v1/messages", Pin: strings.Repeat("a", 64),
		Request: json.RawMessage(`{"model":"` + model + `"}`),
	}
	for _, tc := range []struct {
		name   string
		change func(*phoneLanPreparation)
	}{
		{"wrong protocol", func(r *phoneLanPreparation) { r.Path = "/v1/models" }},
		{"invalid certificate pin", func(r *phoneLanPreparation) { r.Pin = strings.Repeat("A", 64) }},
		{"payload names another model", func(r *phoneLanPreparation) {
			r.Request = json.RawMessage(`{"model":"other"}`)
		}},
		{"stale binding", func(r *phoneLanPreparation) { r.Epoch = 0 }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			binding := valid
			tc.change(&binding)
			data, err := json.Marshal(binding)
			if err != nil {
				t.Fatal(err)
			}
			request := httptest.NewRequest(http.MethodPost, phoneLanPreparePath, nil)
			request.Header.Set("Idempotency-Key", "fixture-operation")
			if _, err := parsePhoneLanPreparation(request, data); err == nil {
				t.Fatal("accepted invalid phone LAN binding")
			}
		})
	}
}
