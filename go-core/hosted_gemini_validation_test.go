package main

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	peernet "github.com/newnoa/newnoa-maas/go-server/network"
)

func TestHostedGeminiRejectsBeforeUpstreamExecution(t *testing.T) {
	const valid = `{"contents":[{"parts":[{"text":"hello"}]}]}`
	const image = `{"contents":[{"parts":[{"inlineData":{"mimeType":"image/png","data":"YQ=="}}]}]}`
	const path = "/v1beta/models/" + hostedFixtureID + ":generateContent"
	for _, tc := range []struct {
		name, method, target, contentType, body string
		catalogStatus, admissionStatus, want    int
		protocol, model                         string
	}{
		{"catalog permission rejected", http.MethodGet, peernet.GeminiModelsPath, "", "", 403, 0, 403, "", ""},
		{"catalog service unavailable", http.MethodGet, peernet.GeminiModelsPath, "", "", 503, 0, 502, "", ""},
		{"inference permission rejected", http.MethodPost, path, "application/json", valid, 401, 0, 401, "", ""},
		{"unsupported deployment type", http.MethodPost, path, "application/json", valid, 200, 0, 404, peernet.VideoPath, "actual"},
		{"incomplete authorization", http.MethodPost, path, "application/json", valid, 200, 0, 502, peernet.GeminiModelsPath, ""},
		{"non JSON input", http.MethodPost, path, "text/plain", valid, 200, 0, 415, peernet.GeminiModelsPath, "actual"},
		{"malformed JSON", http.MethodPost, path, "application/json", "{", 200, 0, 400, peernet.GeminiModelsPath, "actual"},
		{"model inside body", http.MethodPost, path, "application/json", `{"model":"fixture"}`, 200, 0, 400, peernet.GeminiModelsPath, "actual"},
		{"unsupported media", http.MethodPost, path, "application/json", image, 200, 0, 400, peernet.GeminiModelsPath, "actual"},
		{"admission rejected", http.MethodPost, path, "application/json", valid, 200, 429, 429, peernet.GeminiModelsPath, "actual"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/api/v1/client/hosted/models":
					if tc.catalogStatus != 200 {
						w.WriteHeader(tc.catalogStatus)
						return
					}
					modelType := "llm"
					if tc.protocol == peernet.VideoPath {
						modelType = "video"
					}
					json.NewEncoder(w).Encode([]hostedModel{{
						ID: hostedFixtureID, Model: tc.model, ModelType: modelType,
						InferencePath: tc.protocol, Revision: 2,
					}})
				case "/api/v1/me":
					io.WriteString(w, `{"id":"`+hostedFixtureID+`"}`)
				case "/api/v1/client/hosted/dispatches":
					if tc.admissionStatus != 0 {
						w.WriteHeader(tc.admissionStatus)
						return
					}
					t.Error("validation reached admission")
					w.WriteHeader(500)
				default:
					t.Errorf("unexpected control request %s", r.URL.Path)
					w.WriteHeader(500)
				}
			}))
			defer api.Close()
			c := newCore(t.TempDir(), "http://127.0.0.1:1")
			c.control = api.URL
			defer c.shutdown()
			handler := c.hostedInference(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				t.Error("private route fell back to the gateway")
				w.WriteHeader(500)
			}))
			req := newHostedGeminiFixtureRequest(tc.method, tc.target, tc.body)
			req.Header.Set("Content-Type", tc.contentType)
			resp := httptest.NewRecorder()
			handler.ServeHTTP(resp, req)
			if resp.Code != tc.want || !strings.Contains(resp.Body.String(), `"error":{`) {
				t.Fatalf("HTTP %d, want %d with Gemini error: %s", resp.Code, tc.want, resp.Body.String())
			}
		})
	}
}

func TestHostedGeminiCatalogGatewayPaginationAndInvalidPages(t *testing.T) {
	const first = `{"models":[{"name":"models/remote-a","displayName":"First"}],"nextPageToken":"next"}`
	const next = `{"models":[{"name":"models/remote-b","displayName":"Second"}]}`
	for _, tc := range []struct {
		name, initial, following string
		want                     int
	}{
		{"merged pages", first, next, 2},
		{"invalid model name", `{"models":[{"name":"remote-b"}]}`, "", 0},
		{"invalid response", `{"models":null}`, "", 0},
		{"repeated cursor", first, first, 0},
		{"empty nonterminal page", `{"models":[],"nextPageToken":"next"}`, "", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, "/v1beta/models?pageSize=1", nil)
			gateway := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				query := r.URL.Query()
				if query.Get("pageSize") != "1000" {
					t.Error("gateway page size", r.URL)
				}
				switch query.Get("pageToken") {
				case "":
					io.WriteString(w, tc.initial)
				case "next":
					io.WriteString(w, tc.following)
				default:
					t.Error("unexpected page cursor")
					w.WriteHeader(500)
				}
			})
			models := hostedGeminiGatewayCatalog(req, gateway)
			if len(models) != tc.want || tc.want == 2 && (models[0].ID != "remote-a" || models[1].ID != "remote-b") {
				t.Fatalf("gateway catalog %+v, want %d models", models, tc.want)
			}
		})
	}
	t.Run("delegates gateway model details", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/v1beta/models/gateway-model", nil)
		operation, ok := peernet.ParseGeminiRequest(req.Method, req.URL)
		if !ok {
			t.Fatal("gateway detail fixture invalid")
		}
		resp := httptest.NewRecorder()
		gateway := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.RequestURI() != req.URL.RequestURI() {
				t.Error("forwarded detail changed", r.URL)
			}
			io.WriteString(w, `{"name":"models/gateway-model"}`)
		})
		serveHostedGeminiCatalog(resp, req, operation, []hostedModel{{
			ID: hostedFixtureID, Model: "fixture", ModelType: "llm", InferencePath: peernet.GeminiModelsPath,
		}}, gateway)
		if resp.Code != 200 || !strings.Contains(resp.Body.String(), "models/gateway-model") {
			t.Fatalf("gateway detail HTTP %d: %s", resp.Code, resp.Body.String())
		}
	})
}

func TestHostedNativeGeminiMeterCompleteJSONAndInvalidProviderEvents(t *testing.T) {
	const terminal = `{"candidates":[{"finishReason":"STOP","content":{"role":"model","parts":[{"text":"fixture"}]}}],"usageMetadata":{"promptTokenCount":4,"candidatesTokenCount":2}}`
	for _, tc := range []struct {
		name string
		raw  []byte
		sse  bool
		ok   bool
	}{
		{"complete JSON", []byte(terminal), false, true},
		{"truncated JSON", []byte(`{"candidates":`), false, false},
		{"unterminated JSON", []byte(`{"candidates":[{"index":0}]}`), false, false},
		{"invalid stream event", []byte("data: not-json\n\n"), true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			meter, err := newHostedMeter("fixture", peernet.GeminiModelsPath, nil)
			if err != nil {
				t.Fatal(err)
			}
			ct := "application/json"
			if tc.sse {
				ct = "text/event-stream"
			}
			meter.response(tc.sse, ct)
			early, err := meter.feed(tc.raw)
			if len(early) != 0 {
				t.Fatalf("released unverified bytes: %s", early)
			}
			var output []byte
			if err == nil {
				output, err = meter.finish()
			}
			state := meter.snapshot()
			if tc.ok {
				if err != nil || !bytes.Equal(output, tc.raw) || !state.TerminalUsage ||
					state.Reported == nil || state.Reported.OutputTokens == nil || *state.Reported.OutputTokens != 2 {
					t.Fatalf("complete response discarded: state %+v, error %v", state, err)
				}
			} else if err == nil || len(output) != 0 || state.TerminalUsage {
				t.Fatalf("invalid response accepted: output %s, state %+v, error %v", output, state, err)
			}
		})
	}
}

func TestLocalGeminiUsageCaptureDoesNotKeepInvalidProviderCounters(t *testing.T) {
	capture := newUsageCapture(false)
	capture.protocol = peernet.GeminiModelsPath
	capture.parse([]byte(`{"candidates":[{"finishReason":"STOP"}],"usageMetadata":{"promptTokenCount":4,"candidatesTokenCount":2}}`))
	if !capture.completed || capture.report.Output == nil || *capture.report.Output != 2 {
		t.Fatal("valid Gemini usage was not retained")
	}
	capture.parse([]byte("incomplete JSON"))
	if !capture.invalid || capture.completed || capture.report.Output != nil || capture.report.Input != nil {
		t.Fatal("invalid Gemini usage carried forward provider counters")
	}
}
