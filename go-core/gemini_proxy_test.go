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
	"time"

	peernet "github.com/newnoa/newnoa-maas/go-server/network"
)

func TestPublicGeminiProxyUsesAuthorizedRowsAndWireModel(t *testing.T) {
	t.Setenv("NEWNOA_ENV", "dev")
	const key = "nn_fixture_user_api_key"
	const target = "/v1beta/models/gpt-test:streamGenerateContent?alt=sse"
	const payload = `{"contents":[{"parts":[{"text":"hello"}]}]}`
	var authorizations atomic.Int32
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var input map[string]string
		if json.NewDecoder(r.Body).Decode(&input) != nil || input["secret"] != key {
			t.Error("wrong request-scoped caller")
		}
		switch r.URL.Path {
		case "/api/v1/internal/public/models":
			io.WriteString(w, `[{"id":"deployment-a","callableId":"gpt-test","name":"GPT Test","modelType":"llm","inferencePath":"/v1/responses"},{"id":"deployment-b","callableId":"image-test","modelType":"image","inferencePath":"/v1/images/generations"}]`)
		case "/api/v1/internal/public/authorize":
			authorizations.Add(1)
			if input["model"] != "gpt-test" || input["ingressProtocol"] != "/v1beta/models" {
				t.Errorf("incorrect Gemini authorization: %s %s", input["model"], input["ingressProtocol"])
			}
			io.WriteString(w, `{"hosted":false}`)
		default:
			t.Errorf("unexpected control path %s", r.URL.Path)
		}
	}))
	defer api.Close()
	gateway := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		if r.URL.RequestURI() != target || string(raw) != payload {
			t.Error("public Gemini wire request changed")
		}
		if digest, _, err := peernet.VerifyPublicCaller("fixture-internal-service-token-32-bytes", "fixture", r, time.Now()); err != nil || digest != hash(raw) {
			t.Errorf("invalid caller proof: %v", err)
		}
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, "data: {\"candidates\":[]}\n\n")
	}))
	defer gateway.Close()
	selector := newGatewaySelector(api.URL)
	selector.discover = func(context.Context, string, string) ([]gatewayEndpoint, error) {
		return []gatewayEndpoint{{ID: "fixture", Address: gateway.Listener.Addr().String()}}, nil
	}
	selector.probe = func(context.Context, gatewayEndpoint) (time.Duration, error) { return time.Millisecond, nil }
	core := &core{control: api.URL, gateway: gateway.URL, gatewaySelector: selector}
	handler, err := core.publicProxyHandler(publicTestSecret, "fixture-internal-service-token-32-bytes")
	if err != nil {
		t.Fatal(err)
	}
	defer core.publicSVGCancel()
	for _, test := range []struct {
		method, target, body, want string
	}{
		{"GET", "/v1beta/models", "", `"name":"models/gpt-test"`},
		{"GET", "/v1beta/models/gpt-test", "", `"displayName":"GPT Test"`},
		{"POST", target, payload, `"candidates":[]`},
	} {
		r := httptest.NewRequest(test.method, test.target, strings.NewReader(test.body))
		r.Header.Set("X-Newnoa-Public-Proxy", publicTestSecret)
		r.Header.Set("Authorization", "Bearer "+key)
		r.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, r)
		if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), test.want) || strings.Contains(w.Body.String(), "image-test") {
			t.Errorf("%s: status %d, body %s", test.target, w.Code, w.Body.String())
		}
	}
	if authorizations.Load() != 1 {
		t.Fatalf("authorized %d requests, want 1", authorizations.Load())
	}
}

func TestLocalGeminiProxyForwardsAuthorizedCatalogAndStream(t *testing.T) {
	const key = "nn_fixture_user_api_key"
	const streamPath = "/v1beta/models/gpt-test:streamGenerateContent"
	const body = `{"contents":[{"parts":[{"text":"hello"}]}]}`
	var calls atomic.Int32
	gateway := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.Header.Get("X-Api-Key") != key || r.Header.Get("X-Goog-Api-Key") != "" {
			t.Error("caller key was changed or raw header leaked")
		}
		switch r.URL.Path {
		case "/v1beta/models":
			io.WriteString(w, `{"models":[{"name":"models/gpt-test"}]}`)
		case streamPath:
			if raw, _ := io.ReadAll(r.Body); r.URL.RawQuery != "alt=sse" || string(raw) != body {
				t.Error("Gemini request changed")
			}
			w.Header().Set("Content-Type", "text/event-stream")
			io.WriteString(w, "data: {\"candidates\":[]}\n\n")
		default:
			t.Errorf("unexpected path %s", r.URL.Path)
		}
	}))
	defer gateway.Close()
	core := fixedGatewayTestCore(t.TempDir(), gateway.URL)
	if err := core.startProxyAt("", availableProxyPort(t)); err != nil {
		t.Fatal(err)
	}
	defer core.close()

	for _, test := range []struct {
		method, target string
		keys           []string
		wantStatus     int
	}{
		{"GET", "/v1beta/models", []string{key}, 200},
		{"POST", streamPath + "?alt=sse", []string{key}, 200},
		{"POST", streamPath + "?alt=sse", []string{key, key}, 400},
		{"POST", streamPath + "?alt=sse&key=bad", []string{key}, 400},
		{"GET", "/v1beta/models", nil, 401},
	} {
		var input io.Reader
		if test.method == http.MethodPost {
			input = strings.NewReader(body)
		}
		r, err := http.NewRequest(test.method, core.proxyBaseURL()+test.target, input)
		if err != nil {
			t.Fatal(err)
		}
		for _, value := range test.keys {
			r.Header.Add("X-Goog-Api-Key", value)
		}
		r.Header.Set("Content-Type", "application/json")
		res, err := http.DefaultClient.Do(r)
		if err != nil {
			t.Fatal(err)
		}
		raw, _ := io.ReadAll(res.Body)
		res.Body.Close()
		if res.StatusCode != test.wantStatus {
			t.Errorf("%s %s got %d, want %d: %s", test.method, test.target, res.StatusCode, test.wantStatus, raw)
		}
		if test.wantStatus >= 400 && !json.Valid(raw) {
			t.Errorf("not a Gemini JSON error: %s", raw)
		}
	}
	if calls.Load() != 2 {
		t.Fatalf("forwarded %d requests, want 2", calls.Load())
	}
}
