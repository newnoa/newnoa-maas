package main

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	peernet "github.com/newnoa/newnoa-maas/go-server/network"
)

func TestPublicGeminiControlErrorsAndMediaPreflight(t *testing.T) {
	const key = "nn_fixture_user_api_key"
	const testKey = "nn_test_fixture_api_key"
	const session = "ses_fixture_test_session"
	const geminiRequest = `{"contents":[{"parts":[{"text":"fixture"}]}]}`
	var controlCalls atomic.Int32
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		controlCalls.Add(1)
		var input map[string]string
		if err := json.NewDecoder(r.Body).Decode(&input); err != nil {
			t.Error(err)
			w.WriteHeader(500)
			return
		}
		switch r.URL.Path {
		case "/api/v1/internal/public/models":
			if input["secret"] == testKey {
				if input["session"] != session {
					t.Error("test model catalog lost caller session")
				}
				http.Error(w, "fixture private failure info", http.StatusUnauthorized)
				return
			}
			http.Error(w, "fixture private failure info", http.StatusServiceUnavailable)
		case "/api/v1/internal/public/authorize":
			if input["ingressProtocol"] == peernet.GeminiModelsPath {
				http.Error(w, "fixture private failure info", http.StatusForbidden)
				return
			}
			io.WriteString(w, `{"hosted":true}`)
		default:
			t.Errorf("unexpected admission route %s", r.URL.Path)
			w.WriteHeader(500)
		}
	}))
	defer api.Close()
	gateway := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		t.Error("invalid requests reached the gateway")
		w.WriteHeader(500)
	}))
	defer gateway.Close()
	c := &core{control: api.URL, gateway: gateway.URL}
	handler, err := c.publicProxyHandler(publicTestSecret, "fixture-internal-service-token-32-bytes")
	if err != nil {
		t.Fatal(err)
	}
	defer c.publicSVGCancel()

	for _, tc := range []struct {
		name, method, path, body, key, session, idempotency string
		want                                                int
	}{
		{"unsupported Gemini operation", "POST", "/v1beta/models/fixture:countTokens", geminiRequest, key, "", "", 400},
		{"Gemini catalog body", "GET", peernet.GeminiModelsPath, geminiRequest, key, "", "", 400},
		{"Gemini API rejected catalog", "GET", peernet.GeminiModelsPath, "", testKey, session, "", 401},
		{"Gemini API unavailable", "GET", peernet.GeminiModelsPath, "", key, "", "", 502},
		{"Gemini API rejected inference", "POST", "/v1beta/models/fixture:generateContent", geminiRequest, key, "", "", 403},
		{"music missing idempotency", "POST", peernet.MusicPath, `{"model":"fixture"}`, key, "", "", 400},
		{"hosted music media unsupported", "POST", peernet.MusicPath, `{"model":"fixture"}`, key, "", "fixture-request", 400},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(tc.method, tc.path, strings.NewReader(tc.body))
			req.Header.Set("Authorization", "Bearer "+tc.key)
			req.Header.Set("X-Newnoa-Public-Proxy", publicTestSecret)
			req.Header.Set("Content-Type", "application/json")
			if tc.session != "" {
				req.Header.Set("X-Newnoa-Caller-Session", tc.session)
			}
			if tc.idempotency != "" {
				req.Header.Set("Idempotency-Key", tc.idempotency)
			}
			resp := httptest.NewRecorder()
			handler.ServeHTTP(resp, req)
			if resp.Code != tc.want || strings.Contains(resp.Body.String(), "fixture private failure info") {
				t.Fatalf("HTTP %d, want %d without private detail: %s", resp.Code, tc.want, resp.Body.String())
			}
			if strings.HasPrefix(tc.path, "/v1beta/") && !strings.Contains(resp.Body.String(), `"error":{`) {
				t.Fatalf("expected Gemini error: %s", resp.Body.String())
			}
		})
	}
	if count := controlCalls.Load(); count != 4 {
		t.Fatalf("invalid media or Gemini syntax crossed admission: %d calls", count)
	}
}

func TestLocalProxyRejectsInvalidMediaParametersBeforeGateway(t *testing.T) {
	gateway := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		t.Error("invalid media request reached gateway")
		w.WriteHeader(500)
	}))
	defer gateway.Close()
	c := fixedGatewayTestCore(t.TempDir(), gateway.URL)
	if err := c.startProxyAt("", availableProxyPort(t)); err != nil {
		t.Fatal(err)
	}
	defer c.shutdown()
	const task = "a5602a00-d939-48c1-a9c5-07fb46d4555c"
	for _, tc := range []struct{ method, target, body string }{
		{"POST", peernet.VideoPath + "?sort=ignored", `{"model":"fixture"}`},
		{"POST", peernet.MusicPath + "?sort=ignored", `{"model":"fixture"}`},
		{"GET", "/v1/videos/" + task, "{}"},
		{"GET", "/v1/music/tasks/" + task, "{}"},
	} {
		req, err := http.NewRequest(tc.method, c.proxyBaseURL()+tc.target, strings.NewReader(tc.body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer nn_fixture_user_api_key")
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusBadRequest {
			t.Errorf("%s %s HTTP %d", req.Method, req.URL.RequestURI(), resp.StatusCode)
		}
	}
}

func TestLocalGeminiHistoryRetainsPathModelAndRedactsMedia(t *testing.T) {
	const account = "00000000-0000-0000-0000-000000000001"
	const requestID = "00000000-0000-0000-0000-000000000002"
	const requestBody = `{"contents":[{"parts":[{"text":"fixture request"},{"inlineData":{"mimeType":"image/png","data":"encoded-request"}}]}]}`
	const responseBody = `{"candidates":[{"finishReason":"STOP","content":{"parts":[{"text":"fixture output"},{"inlineData":{"mimeType":"image/png","data":"encoded-response"}}]}}]}`
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/client/history/policy" {
			t.Errorf("unexpected remote request %s", r.URL.Path)
			w.WriteHeader(500)
			return
		}
		json.NewEncoder(w).Encode(map[string]any{"id": requestID, "mode": "local"})
	}))
	defer api.Close()
	c := newCore(t.TempDir(), api.URL)
	c.control = api.URL
	configureTestHistorySQLite(t, c.home, account)
	h, err := c.historyStore()
	if err != nil {
		t.Fatal(err)
	}
	store, err := h.manager.forAccount(account)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { c.shutdown(); store.store.Close(); h.db.Close() }()
	handler := h.capture(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		live, err := io.ReadAll(r.Body)
		if err != nil || string(live) != requestBody {
			t.Errorf("history modified live Gemini request: %q %v", live, err)
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("X-Newnoa-Request", requestID)
		io.WriteString(w, responseBody)
	}), account, "key")
	req := httptest.NewRequest(http.MethodPost, "/v1beta/models/fixture-gemini:generateContent", strings.NewReader(requestBody))
	req.Header.Set("Content-Type", "application/json")
	resp := httptest.NewRecorder()
	handler.ServeHTTP(resp, req)
	if resp.Code != 200 || resp.Body.String() != responseBody {
		t.Fatalf("history changed live Gemini response: %q", resp.Body.String())
	}
	records, err := store.store.Query(context.Background(), account, historyQuery{Scope: "own", Limit: 10})
	if err != nil || len(records.Items) != 1 {
		t.Fatalf("Gemini history not recorded: %+v %v", records, err)
	}
	row := records.Items[0]
	if row["model"] != "fixture-gemini" || row["protocol"] != peernet.GeminiModelsPath {
		t.Fatalf("history did not retain negotiated model/protocol: %+v", row)
	}
	detail, err := store.store.Get(context.Background(), account, "own", historyText(row["id"]))
	if err != nil {
		t.Fatal(err)
	}
	for _, field := range []string{"request", "response"} {
		value := historyText(detail[field])
		if !strings.Contains(value, `"contentSaved":false`) || strings.Contains(value, "encoded-") {
			t.Fatalf("captured %s was not redacted: %s", field, value)
		}
	}
}

func TestGeminiManagedAliasRewritesOnlyTheAuthorizedPath(t *testing.T) {
	const alias = "managed-fixture"
	const upstream = "authorized-model"
	const key = "nref_fixture_owned_key"
	c := &core{modelAliases: map[string]agentModelRoute{
		"gemini\n" + alias: {Model: upstream, Keys: map[string]bool{managedAgentKeyHash(key): true}},
	}}
	makeRequest := func() *http.Request {
		return httptest.NewRequest(http.MethodPost, "/v1beta/models/"+alias+":streamGenerateContent?alt=sse", nil)
	}
	req := makeRequest()
	if err := c.resolveManagedModel(req, "Bearer "+key); err != nil ||
		req.URL.RequestURI() != "/v1beta/models/"+upstream+":streamGenerateContent?alt=sse" {
		t.Fatalf("authorized managed model was not rewritten: %s %v", req.URL, err)
	}
	req = makeRequest()
	if err := c.resolveManagedModel(req, "Bearer nref_fixture_other_key"); err == nil || req.URL.Path != "/v1beta/models/"+alias+":streamGenerateContent" {
		t.Fatalf("changed unapproved managed model: %s %v", req.URL, err)
	}
	c.modelAliases["gemini\n"+alias] = agentModelRoute{Model: "invalid/upstream", Keys: map[string]bool{managedAgentKeyHash(key): true}}
	req = makeRequest()
	if err := c.resolveManagedModel(req, "Bearer "+key); err == nil || req.URL.Path != "/v1beta/models/"+alias+":streamGenerateContent" {
		t.Fatalf("invalid configured target was accepted: %s %v", req.URL, err)
	}
}
