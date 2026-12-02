package main

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestGeminiGatewayBindsNativeAndTranslatedExecution(t *testing.T) {
	for _, target := range []struct {
		protocol, targetURI, authorization, googleKey, anthropicKey, answer string
	}{
		{"/v1beta/models", "/v1beta/models/real-model:generateContent", "", "fixture-upstream", "",
			`{"candidates":[{"content":{"role":"model","parts":[{"text":"ok","thoughtSignature":"fixture"}]},"finishReason":"STOP"}],"usageMetadata":{"promptTokenCount":10,"candidatesTokenCount":7,"cachedContentTokenCount":3}}`},
		{"/v1/chat/completions", "/v1/chat/completions", "Bearer fixture-upstream", "", "",
			`{"id":"chat_fixture","choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":10,"completion_tokens":7,"prompt_tokens_details":{"cached_tokens":3}}}`},
		{"/v1/responses", "/v1/responses", "Bearer fixture-upstream", "", "",
			`{"id":"resp_fixture","status":"incomplete","incomplete_details":{"reason":"max_output_tokens"},"output":[{"type":"message","content":[{"type":"output_text","text":"ok"}]}],"usage":{"input_tokens":10,"output_tokens":7,"input_tokens_details":{"cached_tokens":3}}}`},
		{"/v1/messages", "/v1/messages", "", "", "fixture-upstream",
			`{"id":"msg_fixture","type":"message","role":"assistant","content":[{"type":"text","text":"ok"}],"stop_reason":"end_turn","usage":{"input_tokens":7,"output_tokens":7,"cache_read_input_tokens":3}}`},
	} {
		t.Run(target.protocol, func(t *testing.T) {
			const raw = `{"contents":[{"role":"user","parts":[{"text":"hello"}]}],"generationConfig":{"maxOutputTokens":20}}`
			const inbound = "/v1beta/models/gpt-test:generateContent"
			const deployment = "c0414929-863d-4c2b-a3cc-9f75c454be10"
			var executionDigest string
			var finalized map[string]any
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				data, _ := io.ReadAll(r.Body)
				sha := sha256.Sum256(append([]byte("POST "+target.targetURI+"\n"), data...))
				if r.URL.RequestURI() != target.targetURI || executionDigest != hex.EncodeToString(sha[:]) ||
					r.Header.Get("Authorization") != target.authorization || r.Header.Get("X-Goog-Api-Key") != target.googleKey ||
					r.Header.Get("X-Api-Key") != target.anthropicKey {
					t.Error("wrong upstream destination, credentials or execution binding")
				}
				if target.protocol == "/v1beta/models" && string(data) != raw {
					t.Error("Gemini native body changed")
				}
				w.Header().Set("Content-Type", "application/json")
				io.WriteString(w, target.answer)
			}))
			defer upstream.Close()
			api := meterFixtureServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var input map[string]any
				json.NewDecoder(r.Body).Decode(&input)
				route := map[string]any{"model": "real-model", "deploymentId": deployment, "revision": 3, "modelType": "llm", "inferencePath": target.protocol}
				switch {
				case strings.HasSuffix(r.URL.Path, "/authorize"):
					if input["model"] != "gpt-test" || input["ingressProtocol"] != "/v1beta/models" {
						t.Error("wrong ingress authorization")
					}
					json.NewEncoder(w).Encode(route)
				case strings.HasSuffix(r.URL.Path, "/dispatches"):
					digest := sha256.Sum256([]byte("POST " + inbound + "\n" + raw))
					if input["model"] != deployment || input["ingressProtocol"] != "/v1beta/models" ||
						input["inferencePath"] != target.protocol || input["bodyDigest"] != hex.EncodeToString(digest[:]) {
						t.Error("wrong dispatch binding")
					}
					executionDigest, _ = input["executionDigest"].(string)
					route["requestId"], route["permit"], route["endpoint"], route["apiKey"] = "gemini-test", "once", upstream.URL, "fixture-upstream"
					json.NewEncoder(w).Encode(route)
				case strings.HasSuffix(r.URL.Path, "/consume"):
					if input["executionDigest"] != executionDigest || executionDigest == "" {
						t.Error("permit consumed without execution binding")
					}
					io.WriteString(w, "{}")
				case strings.HasSuffix(r.URL.Path, "/finalize"):
					finalized = meterFixtureSelectedEvidence(r, input)
					io.WriteString(w, "{}")
				default:
					io.WriteString(w, "{}")
				}
			}))
			defer api.Close()
			g := newGateway(api.URL, "internal", "g", []string{"127.0.0.1"})
			r := httptest.NewRequest(http.MethodPost, inbound, strings.NewReader(raw))
			r.Header.Set("Content-Type", "application/json")
			r.Header.Set("X-Api-Key", "consumer")
			r.Header.Set("Authorization", "Bearer ses_client_login")
			w := httptest.NewRecorder()
			g.ServeHTTP(w, r)
			if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), `"text":"ok"`) ||
				finalized["status"] != "succeeded" || finalized["inputTokens"] != float64(10) || finalized["outputTokens"] != float64(7) {
				t.Fatalf("status=%d finalized=%v body=%s", w.Code, finalized, w.Body.String())
			}
			if target.protocol == "/v1/responses" && !strings.Contains(w.Body.String(), `"finishReason":"MAX_TOKENS"`) {
				t.Fatalf("output limit result did not reach Gemini caller: %s", w.Body.String())
			}
		})
	}
}

func TestGeminiGatewayUsesAuthorizedCatalog(t *testing.T) {
	const key = "authorized-test-key"
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var request map[string]string
		if !strings.HasSuffix(r.URL.Path, "/models") || json.NewDecoder(r.Body).Decode(&request) != nil ||
			request["secret"] != key || request["session"] != "ses_fixture" ||
			request["ingressProtocol"] != "/v1beta/models" {
			t.Error("wrong catalog authorization request")
			w.WriteHeader(http.StatusForbidden)
			return
		}
		io.WriteString(w, `[{"id":"deployment-a","callableId":"gpt-test","name":"GPT Test","modelType":"llm","inferencePath":"/v1/responses"},{"id":"deployment-b","callableId":"image-test","modelType":"image","inferencePath":"/v1/images/generations"}]`)
	}))
	defer api.Close()
	server := newGateway(api.URL, "internal", "g", []string{"127.0.0.1"})
	request := httptest.NewRequest(http.MethodGet, "/v1beta/models", nil)
	request.Header.Set("X-Api-Key", key)
	request.Header.Set("Authorization", "Bearer ses_fixture")
	w := httptest.NewRecorder()
	server.ServeHTTP(w, request)
	if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), "models/gpt-test") || strings.Contains(w.Body.String(), "image-test") {
		t.Fatalf("catalog returned %d %s", w.Code, w.Body.String())
	}
}

func TestGeminiGatewayStreamsLateUsage(t *testing.T) {
	const model = "gpt-test"
	const deployment = "c0414929-863d-4c2b-a3cc-9f75c454be10"
	const target = "/v1beta/models/" + model + ":streamGenerateContent?alt=sse"
	const raw = `{"contents":[{"role":"user","parts":[{"text":"hello"}]}]}`
	for _, scenario := range []struct{ protocol, answer string }{
		{"/v1beta/models", "data: {\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"ok\"}]},\"finishReason\":\"STOP\"}]}\n\ndata: {\"usageMetadata\":{\"promptTokenCount\":10,\"candidatesTokenCount\":7,\"thoughtsTokenCount\":2}}\n\n"},
		{"/v1/chat/completions", "data: {\"id\":\"chat_fixture\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"ok\"},\"finish_reason\":\"stop\"}]}\n\ndata: {\"choices\":[],\"usage\":{\"prompt_tokens\":10,\"completion_tokens\":9}}\n\ndata: [DONE]\n\n"},
		{"/v1/responses", "data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp_fixture\"}}\n\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\"ok\"}\n\ndata: {\"type\":\"response.incomplete\",\"response\":{\"id\":\"resp_fixture\",\"status\":\"incomplete\",\"incomplete_details\":{\"reason\":\"max_output_tokens\"},\"usage\":{\"input_tokens\":10,\"output_tokens\":9}}}\n\n"},
	} {
		t.Run(scenario.protocol, func(t *testing.T) {
			var final map[string]any
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "text/event-stream")
				for _, chunk := range strings.SplitAfter(scenario.answer, "\n\n") {
					io.WriteString(w, chunk)
					w.(http.Flusher).Flush()
				}
			}))
			defer upstream.Close()
			api := meterFixtureServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var input map[string]any
				json.NewDecoder(r.Body).Decode(&input)
				route := map[string]any{"model": model, "deploymentId": deployment, "revision": 3, "modelType": "llm", "inferencePath": scenario.protocol}
				switch {
				case strings.HasSuffix(r.URL.Path, "/authorize"):
					json.NewEncoder(w).Encode(route)
				case strings.HasSuffix(r.URL.Path, "/dispatches"):
					digest := sha256.Sum256([]byte("POST " + target + "\n" + raw))
					if input["bodyDigest"] != hex.EncodeToString(digest[:]) {
						t.Error("stream query missing from request binding")
					}
					route["requestId"], route["permit"], route["endpoint"] = "gemini-stream", "once", upstream.URL
					json.NewEncoder(w).Encode(route)
				case strings.HasSuffix(r.URL.Path, "/finalize"):
					final = meterFixtureSelectedEvidence(r, input)
					io.WriteString(w, "{}")
				default:
					io.WriteString(w, "{}")
				}
			}))
			defer api.Close()
			gateway := newGateway(api.URL, "internal", "g", []string{"127.0.0.1"})
			request := httptest.NewRequest(http.MethodPost, target, strings.NewReader(raw))
			request.Header.Set("Authorization", "Bearer ses_fixture")
			request.Header.Set("X-Api-Key", "fixture")
			request.Header.Set("Content-Type", "application/json")
			w := httptest.NewRecorder()
			gateway.ServeHTTP(w, request)
			if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), `"text":"ok"`) ||
				!strings.Contains(w.Body.String(), `"usageMetadata"`) || final["status"] != "succeeded" ||
				final["inputTokens"] != float64(10) || final["outputTokens"] != float64(9) {
				t.Fatalf("received %d %s with finalization %v", w.Code, w.Body.String(), final)
			}
			if scenario.protocol == "/v1/responses" && !strings.Contains(w.Body.String(), `"finishReason":"MAX_TOKENS"`) {
				t.Fatalf("output limit SSE did not reach Gemini caller: %s", w.Body.String())
			}
		})
	}
}
