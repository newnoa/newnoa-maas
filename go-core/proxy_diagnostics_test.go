package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

func TestProxyDiagnosticsWithoutConfiguredKeyStopsAtLocalAuthentication(t *testing.T) {
	gateway := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Error("credential-less diagnostic must stop at the local proxy")
		http.Error(w, "unexpected request", http.StatusServiceUnavailable)
	}))
	defer gateway.Close()
	c := fixedGatewayTestCore(t.TempDir(), gateway.URL)
	defer c.close()
	if err := c.bindStartupPort(availableProxyPort(t)); err != nil {
		t.Fatal(err)
	}
	got := c.diagnoseProxy()
	if got["status"] != "authorization_rejected" || got["httpStatus"] != http.StatusUnauthorized {
		t.Fatalf("expected local authentication response, got %v", got)
	}
}

func TestProxyDiagnosticsUsesOnlyActiveAccountsCharityKey(t *testing.T) {
	const session = "ses_test_account"
	const charityID = "00000000-0000-4000-8000-000000000042"
	key := "nn_" + strings.Repeat("x", 40)
	var missing atomic.Bool
	control := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+session {
			t.Error("expected the active session")
		}
		switch r.Method + " " + r.URL.Path {
		case "GET /api/v1/me":
			w.Write([]byte(`{"id":"00000000-0000-4000-8000-000000000001"}`))
		case "GET /api/v1/me/api-keys":
			rows := []map[string]string{{"id": "00000000-0000-4000-8000-000000000111", "systemKind": "domestic-paid"}}
			if !missing.Load() {
				rows = append(rows, map[string]string{"id": charityID, "systemKind": "charity"})
			}
			json.NewEncoder(w).Encode(rows)
		case "POST /api/v1/me/api-keys/" + charityID + "/copy-secret":
			json.NewEncoder(w).Encode(map[string]string{"secret": key})
		case "GET /api/v1/client/hosted/models":
			if r.Header.Get("X-Api-Key") != key {
				t.Error("expected the charity key")
			}
			w.Write([]byte(`[]`))
		default:
			t.Error("unexpected API operation", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer control.Close()
	gateway := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if missing.Load() || r.Method != http.MethodGet || r.URL.Path != "/v1/models" || r.Header.Get("X-Api-Key") != key {
			t.Error("unexpected proxy catalog operation")
		}
		w.Write([]byte(`{"data":[]}`))
	}))
	defer gateway.Close()
	c := fixedGatewayTestCore(t.TempDir(), gateway.URL)
	c.control = control.URL
	defer c.close()
	if err := c.bindStartupPort(availableProxyPort(t)); err != nil {
		t.Fatal(err)
	}
	c.setProxySession(session)
	got := c.diagnoseProxy()
	if got["status"] != "reachable" || got["httpStatus"] != http.StatusOK {
		t.Fatalf("expected an authenticated catalog, got %v", got)
	}
	raw, _ := json.Marshal(got)
	if strings.Contains(string(raw), key) || strings.Contains(string(raw), session) {
		t.Fatal("probe leaked a credential")
	}
	missing.Store(true)
	if got := c.diagnoseProxy(); got["status"] != "charity_key_unavailable" {
		t.Fatalf("expected a charity key lookup error, got %v", got)
	}
}

func TestProxyDiagnosticsFixedCatalogAndSanitizedResults(t *testing.T) {
	status, body, calls := 200, `{"data":[]}`, 0
	gateway := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		if r.Method != "GET" || r.URL.Path != "/v1/models" || r.Header.Get("X-Api-Key") != "nn_"+strings.Repeat("x", 40) {
			t.Error("unexpected probe")
		}
		w.WriteHeader(status)
		w.Write([]byte(body))
	}))
	defer gateway.Close()
	c := fixedGatewayTestCore(t.TempDir(), gateway.URL)
	defer c.close()
	if c.diagnoseProxy()["status"] != "stopped" || calls != 0 {
		t.Fatal("stopped proxy probed")
	}
	if err := startProxyRPC(t, c, availableProxyPort(t)); err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		code       int
		body, want string
	}{{200, `{"data":[]}`, "reachable"}, {401, "private-secret", "authorization_rejected"}, {403, "private-secret", "authorization_rejected"}, {503, "private-secret", "unavailable"}, {302, "private-secret", "unavailable"}, {200, `{"data":null}`, "invalid_response"}, {200, `{"data":{}}`, "invalid_response"}, {200, strings.Repeat("x", maxFrame+1), "invalid_response"}} {
		status, body = test.code, test.body
		got := c.diagnoseProxy()
		if got["status"] != test.want {
			t.Fatalf("%v", got)
		}
		raw, _ := json.Marshal(got)
		if strings.Contains(string(raw), "private-secret") || strings.Contains(string(raw), c.localKey) {
			t.Fatal("probe leaked content")
		}
	}
	if calls != 8 {
		t.Fatal("unexpected request count", calls)
	}
	if _, err := c.handle("proxy.diagnose", json.RawMessage(`{"url":"http://other"}`)); err == nil {
		t.Fatal("caller network target accepted")
	}
}
