package main

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	peernet "github.com/newnoa/newnoa-maas/go-server/network"
)

func TestHostedGeminiUsesAuthorizedProtocolAndSettlesReportedUsage(t *testing.T) {
	const raw = `{"contents":[{"role":"user","parts":[{"text":"hello"}]}]}`
	for _, test := range []struct {
		name, protocol, upstreamPath, authHeader, authValue, upstream, want string
		stream                                                              bool
		outputTokens                                                        float64
	}{
		{"Chat SSE", "/v1/chat/completions", "/custom/v1/chat/completions", "Authorization", "Bearer up_key",
			"data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"hiya\"},\"finish_reason\":\"stop\"}]}\n\ndata: {\"choices\":[],\"usage\":{\"prompt_tokens\":9,\"completion_tokens\":3}}\n\ndata: [DONE]\n\n",
			`"text":"hiya"`, true, 3},
		{"Responses JSON", "/v1/responses", "/custom/v1/responses", "Authorization", "Bearer up_key",
			`{"status":"completed","output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":"hiya"}]}],"usage":{"input_tokens":9,"output_tokens":3}}`,
			`"text":"hiya"`, false, 3},
		{"Messages JSON", "/v1/messages", "/custom/v1/messages", "X-Api-Key", "up_key",
			`{"type":"message","role":"assistant","content":[{"type":"text","text":"hiya"}],"stop_reason":"end_turn","usage":{"input_tokens":9,"output_tokens":3}}`,
			`"text":"hiya"`, false, 3},
		{"Native Gemini SSE", peernet.GeminiModelsPath, "/custom/v1beta/models/actual-model:streamGenerateContent?alt=sse", "X-Goog-Api-Key", "up_key",
			"data: {\"candidates\":[{\"index\":0,\"content\":{\"role\":\"model\",\"parts\":[{\"text\":\"hiya\",\"thoughtSignature\":\"opaque\"}]}},{\"index\":1,\"finishReason\":\"STOP\"}]}\n\ndata: {\"usageMetadata\":{\"promptTokenCount\":9,\"candidatesTokenCount\":3,\"thoughtsTokenCount\":2}}\n\n",
			`"thoughtSignature":"opaque"`, true, 5},
	} {
		t.Run(test.name, func(t *testing.T) {
			target, ok := peernet.GeminiGenerateTarget(hostedFixtureID, test.stream)
			if !ok {
				t.Fatal("invalid fixture request")
			}
			upstreamCalls, dispatchCalls, fallback := 0, 0, 0
			var finished map[string]any
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				upstreamCalls++
				if r.URL.RequestURI() != test.upstreamPath || r.Header.Get(test.authHeader) != test.authValue {
					t.Errorf("upstream request target/auth invalid %s", r.URL.RequestURI())
				}
				if test.protocol == "/v1/messages" && r.Header.Get("Anthropic-Version") != "2023-06-01" {
					t.Error("Anthropic-Version missing")
				}
				received, err := io.ReadAll(r.Body)
				if err != nil {
					t.Error(err)
				}
				if test.protocol == peernet.GeminiModelsPath {
					if string(received) != raw {
						t.Error("native body changed")
					}
				} else if !strings.Contains(string(received), `"model":"actual-model"`) {
					t.Error("converted request missing upstream model")
				}
				if test.stream {
					w.Header().Set("Content-Type", "text/event-stream")
				} else {
					w.Header().Set("Content-Type", "application/json")
				}
				io.WriteString(w, test.upstream)
			}))
			defer upstream.Close()
			api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if hostedMeterFixtureAck(t, w, r) {
					return
				}
				switch r.URL.Path {
				case "/api/v1/client/hosted/models":
					json.NewEncoder(w).Encode([]map[string]any{{
						"id": hostedFixtureID, "name": "Fixture", "model": "actual-model", "modelType": "llm",
						"inferencePath": test.protocol, "revision": 2,
					}})
				case "/api/v1/me":
					io.WriteString(w, `{"id":"`+hostedFixtureID+`"}`)
				case "/api/v1/client/hosted/dispatches":
					dispatchCalls++
					var body map[string]any
					if json.NewDecoder(r.Body).Decode(&body) != nil || body["model"] != hostedFixtureID ||
						body["inferencePath"] != test.protocol || body["ingressProtocol"] != peernet.GeminiModelsPath ||
						body["bodyDigest"] != hash([]byte("POST "+target.RequestURI()+"\n"+raw)) {
						t.Errorf("incorrect reserve identity %v", body)
					}
					encodeHostedGeminiDispatch(w, test.protocol, 2)
				case "/api/v1/client/hosted/dispatches/" + hostedFixtureID + "/finish":
					if err := decodeHostedFixtureClosure(t, r, &finished); err != nil {
						t.Error(err)
					}
					io.WriteString(w, `{"finalized":true}`)
				default:
					t.Errorf("unrecognized test control request %s", r.URL)
					w.WriteHeader(404)
				}
			}))
			defer api.Close()
			c := newCore(t.TempDir(), "http://127.0.0.1:1")
			c.control, c.onlineSupply = api.URL, fixturePublicPolicy(upstream)
			defer c.shutdown()
			handler := c.hostedInference(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				fallback++
				w.WriteHeader(502)
			}))
			request := newHostedGeminiFixtureRequest(http.MethodPost, target.RequestURI(), raw)
			response := httptest.NewRecorder()
			handler.ServeHTTP(response, request)
			if response.Code != 200 || upstreamCalls != 1 || dispatchCalls != 1 || fallback != 0 ||
				!strings.Contains(response.Body.String(), test.want) {
				t.Fatalf("status=%d upstream=%d dispatch=%d fallback=%d body=%s", response.Code, upstreamCalls, dispatchCalls, fallback, response.Body.String())
			}
			if finished["status"] != "succeeded" || finished["inputTokens"] != float64(9) || finished["outputTokens"] != test.outputTokens {
				t.Fatalf("reported usage=%v", finished)
			}
		})
	}
}

func TestHostedGeminiRouteChangeAbortsWithoutFallback(t *testing.T) {
	var aborts int
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/client/hosted/models":
			json.NewEncoder(w).Encode([]map[string]any{{
				"id": hostedFixtureID, "model": "actual-model", "modelType": "llm",
				"inferencePath": "/v1/chat/completions", "revision": 2,
			}})
		case "/api/v1/me":
			io.WriteString(w, `{"id":"`+hostedFixtureID+`"}`)
		case "/api/v1/client/hosted/dispatches":
			encodeHostedGeminiDispatch(w, "/v1/chat/completions", 3)
		case "/api/v1/client/hosted/dispatch-attempts/abort":
			aborts++
			hostedMeterFixtureAck(t, w, r)
		default:
			t.Errorf("execution or checkpoint after route change: %s", r.URL)
			w.WriteHeader(404)
		}
	}))
	defer api.Close()
	c := newCore(t.TempDir(), "http://127.0.0.1:1")
	c.control = api.URL
	defer c.shutdown()
	handler := c.hostedInference(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		t.Error("fell back after selecting the private hosted model")
		w.WriteHeader(404)
	}))
	r := newHostedGeminiFixtureRequest(http.MethodPost, "/v1beta/models/"+hostedFixtureID+":generateContent",
		`{"contents":[{"role":"user","parts":[{"text":"hello"}]}]}`)
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, r)
	if w.Code != 502 || aborts != 1 || !strings.Contains(w.Body.String(), `"error":{`) {
		t.Fatalf("status=%d abort=%d body=%s", w.Code, aborts, w.Body.String())
	}
}

func TestPublicProxyHostedGeminiUsesAuthorizedAlias(t *testing.T) {
	const protocol = "/v1/chat/completions"
	const path = "/v1beta/models/public-gpt:generateContent"
	const raw = `{"contents":[{"role":"user","parts":[{"text":"hello"}]}]}`
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var request map[string]any
		if r.URL.Path != "/custom/v1/chat/completions" || r.Header.Get("Authorization") != "Bearer up_key" ||
			r.Header.Get("X-Newnoa-Public-Proxy") != "" || json.NewDecoder(r.Body).Decode(&request) != nil ||
			request["model"] != "actual-model" {
			t.Error("public authorization was not rewritten to the hosted upstream")
		}
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, `{"choices":[{"index":0,"message":{"content":"hello"},"finish_reason":"stop"}]}`)
	}))
	defer upstream.Close()
	var finish map[string]any
	api := privateControlTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if hostedMeterFixtureAck(t, w, r) {
			return
		}
		if strings.HasSuffix(r.URL.Path, "/finish") {
			if err := decodeHostedFixtureClosure(t, r, &finish); err != nil {
				t.Error(err)
			}
			io.WriteString(w, `{"finalized":true}`)
			return
		}
		var request map[string]any
		if json.NewDecoder(r.Body).Decode(&request) != nil || request["ingressProtocol"] != peernet.GeminiModelsPath ||
			request["secret"] != "fixture_user_api_key" || r.Header.Get("Authorization") != "Bearer internal-test" {
			t.Errorf("missing public model authorization: %s %v", r.URL, request)
		}
		switch r.URL.Path {
		case "/api/v1/internal/public/authorize":
			if request["model"] != "public-gpt" {
				t.Error("public caller model ID lost")
			}
			json.NewEncoder(w).Encode(map[string]any{"hosted": true, "deploymentId": hostedFixtureID,
				"model": "actual-model", "modelType": "llm", "inferencePath": protocol, "revision": 5})
		case "/api/v1/internal/public/hosted/dispatches":
			if request["model"] != hostedFixtureID || request["inferencePath"] != protocol ||
				request["bodyDigest"] != hash([]byte("POST "+path+"\n"+raw)) {
				t.Errorf("dispatch does not match authorized public path: %v", request)
			}
			encodeHostedGeminiDispatch(w, protocol, 5)
		default:
			t.Errorf("unexpected public control path: %s", r.URL)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer api.Close()
	home := t.TempDir()
	c := &core{home: home, control: api.URL, gateway: "http://127.0.0.1:1", onlineSupply: fixturePublicPolicy(upstream)}
	h, err := c.publicProxyHandler(publicTestSecret, "internal-test")
	if err != nil {
		t.Fatal(err)
	}
	r := httptest.NewRequest(http.MethodPost, path, strings.NewReader(raw))
	r.Header.Set("Authorization", "Bearer fixture_user_api_key")
	r.Header.Set("X-Newnoa-Public-Proxy", publicTestSecret)
	r.Header.Set("X-Newnoa-Caller-IP", "203.0.113.9")
	r.Header.Set("Content-Type", "application/json")
	response := httptest.NewRecorder()
	h.ServeHTTP(response, r)
	if response.Code != 200 || !strings.Contains(response.Body.String(), `"modelVersion":"public-gpt"`) ||
		strings.Contains(response.Body.String(), "usageMetadata") || finish["status"] != "succeeded" ||
		finish["inputTokens"] != nil || finish["outputTokens"] != nil {
		t.Fatalf("unexpected response or fabricated usage: %d %s %v", response.Code, response.Body.String(), finish)
	}
	entries, err := os.ReadDir(home)
	if err != nil || len(entries) != 0 || c.history != nil {
		t.Fatalf("public hosted request opened local storage: %v", err)
	}
}

func TestHostedGeminiCatalogMergesScopesAndPaginates(t *testing.T) {
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/client/hosted/models" {
			t.Error("unexpected control route", r.URL.Path)
		}
		json.NewEncoder(w).Encode([]map[string]any{
			{"id": hostedFixtureID, "callableId": "wrong-alias", "name": "Private", "modelType": "llm", "inferencePath": "/v1/responses", "revision": 2},
			{"id": "bbbbbbbb-bbbb-cccc-dddd-eeeeeeeeeeee", "modelType": "image", "inferencePath": "/v1/images/generations"},
		})
	}))
	defer api.Close()
	c := newCore(t.TempDir(), "http://127.0.0.1:1")
	c.control = api.URL
	defer c.shutdown()
	var gatewayCalls int
	handler := c.hostedInference(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gatewayCalls++
		if r.URL.RequestURI() != "/v1beta/models?pageSize=1000" {
			t.Error("Gateway pagination request", r.URL)
		}
		peernet.WriteGeminiCatalog(w, peernet.GeminiRequest{Operation: peernet.GeminiListModels}, []peernet.GeminiCatalogModel{
			{ID: "gateway-fixture", ModelType: "llm", Name: "Gateway", InferencePath: "/v1/chat/completions"},
		})
	}))
	read := func(path string) []byte {
		r := newHostedGeminiFixtureRequest(http.MethodGet, path, "")
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, r)
		if w.Code != 200 {
			t.Fatalf("status=%d body=%s", w.Code, w.Body.String())
		}
		return w.Body.Bytes()
	}
	var first struct {
		Models        []struct{ Name string }
		NextPageToken string
	}
	if err := json.Unmarshal(read("/v1beta/models?pageSize=1"), &first); err != nil || len(first.Models) != 1 ||
		first.Models[0].Name != "models/"+hostedFixtureID || first.NextPageToken == "" {
		t.Fatalf("wrong first page %+v %v", first, err)
	}
	second := string(read("/v1beta/models?pageSize=1&pageToken=" + first.NextPageToken))
	if !strings.Contains(second, "models/gateway-fixture") || strings.Contains(second, "models/"+hostedFixtureID) {
		t.Fatalf("wrong next page: %s", second)
	}
	detail := string(read("/v1beta/models/" + hostedFixtureID))
	if !strings.Contains(detail, `"displayName":"Private"`) || gatewayCalls != 2 {
		t.Fatalf("wrong private detail/route: %s gateway=%d", detail, gatewayCalls)
	}
}

func TestHostedGeminiMeterWaitsForFinalUsageAtEOF(t *testing.T) {
	meter, err := newHostedMeter("actual-model", peernet.GeminiModelsPath, nil)
	if err != nil {
		t.Fatal(err)
	}
	meter.response(true, "text/event-stream")
	finish := []byte("data: {\"candidates\":[{\"finishReason\":\"STOP\"}],\"usageMetadata\":{\"promptTokenCount\":7,\"candidatesTokenCount\":1}}\n\n")
	if _, err = meter.feed(finish); err != nil {
		t.Fatal(err)
	}
	if state := meter.snapshot(); state.TerminalUsage || !state.ResponseStarted || state.Reported == nil ||
		state.Reported.OutputTokens == nil ||
		*state.Reported.OutputTokens != 1 {
		t.Fatalf("meter committed terminal usage before EOF: %+v", state)
	}
	latest := []byte("data: {\"usageMetadata\":{\"promptTokenCount\":7,\"candidatesTokenCount\":2,\"thoughtsTokenCount\":1}}\n\n")
	if _, err = meter.feed(latest); err != nil {
		t.Fatal(err)
	}
	if _, err = meter.finish(); err != nil {
		t.Fatal(err)
	}
	if state := meter.snapshot(); !state.TerminalUsage || state.Reported == nil || state.Reported.OutputTokens == nil ||
		*state.Reported.OutputTokens != 3 || state.Reported.CachedInputTokens != nil {
		t.Fatalf("final reported usage lost or fabricated: %+v", state)
	}
}

func newHostedGeminiFixtureRequest(method, target, body string) *http.Request {
	r := httptest.NewRequest(method, target, strings.NewReader(body))
	r.Header.Set("Authorization", "Bearer ses_fixture")
	r.Header.Set("X-Api-Key", "nn_fixture")
	r.Header.Set("Content-Type", "application/json")
	return r
}

func encodeHostedGeminiDispatch(w http.ResponseWriter, protocol string, revision int64) {
	json.NewEncoder(w).Encode(map[string]any{
		"accountId": hostedFixtureID, "keyId": hostedFixtureID, "requestId": hostedFixtureID,
		"reportToken": hostedFixtureReportToken, "model": "actual-model", "modelType": "llm",
		"endpoint": "http://upstream.test/custom", "apiKey": "up_key", "inferencePath": protocol, "revision": revision,
	})
}
