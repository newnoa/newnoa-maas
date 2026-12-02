package main

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
)

func TestSubmitMusicReservesAndReportsSupplierOutcome(t *testing.T) {
	const model = "public-music"
	const upstreamModel = "supplier-music"
	const path = "/v1/music/generations"
	const idempotency = "music-fixture"
	tests := []struct {
		name, body, wantReport, wantPublicStatus string
		providerCode, wantCode                   int
	}{
		{"accepted", `{"task_id":"provider-music"}`, "submitted", "queued", 200, 202},
		{"provider unavailable", `{}`, "unknown", "in_progress", 503, 202},
		{"provider refuses options", `{}`, "failed", "failed", 422, 502},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv("NEWNOA_VIDEO_RECEIPT_DIR", filepath.Join(t.TempDir(), "receipts"))
			supplier := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var body musicInput
				if r.Method != http.MethodPost || r.URL.Path != path ||
					r.Header.Get("Authorization") != "Bearer supplier-fixture" ||
					r.Header.Get("Idempotency-Key") != mediaFixtureID ||
					json.NewDecoder(r.Body).Decode(&body) != nil ||
					body.Model != upstreamModel || body.Operation != "music" || body.Prompt != "guitar" || !body.MaxMode {
					t.Errorf("unexpected music submission %+v", body)
				}
				w.WriteHeader(tt.providerCode)
				io.WriteString(w, tt.body)
			}))
			t.Cleanup(supplier.Close)

			reports := make(chan map[string]any, 1)
			control := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var body map[string]any
				if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
					t.Error(err)
				}
				switch strings.TrimPrefix(r.URL.Path, "/api/v1/internal") {
				case "/authorize":
					if body["model"] != model || body["secret"] != "caller-fixture" {
						t.Errorf("wrong authorize inputs %v", body)
					}
					json.NewEncoder(w).Encode(map[string]any{"model": upstreamModel, "inferencePath": path, "deploymentId": mediaFixtureID, "revision": 1})
				case "/dispatches":
					if body["musicOperation"] != "music" || body["musicMaxMode"] != true || body["idempotencyKey"] != idempotency {
						t.Errorf("wrong admission inputs %v", body)
					}
					json.NewEncoder(w).Encode(dispatchResult{
						admissionState: admissionState{ExecutionTimeoutSeconds: json.RawMessage("300")},
						ID:             mediaFixtureID, Permit: "permit-fixture", Key: "prior-fixture", PooledCredential: true,
						ModelType: "music", Model: upstreamModel, DeploymentID: mediaFixtureID, Revision: 1,
					})
				case "/dispatches/" + mediaFixtureID + "/consume":
					json.NewEncoder(w).Encode(map[string]string{"endpoint": supplier.URL + path, "apiKey": "supplier-fixture"})
				case "/music/" + mediaFixtureID + "/report":
					io.WriteString(w, "{}")
					reports <- body
				default:
					t.Errorf("unexpected control path %s", r.URL.Path)
					http.NotFound(w, r)
				}
			}))
			t.Cleanup(control.Close)

			gw := newGateway(control.URL, "internal-fixture", "test-gateway", []string{"127.0.0.1"})
			request := httptest.NewRequest(http.MethodPost, path, strings.NewReader(`{"model":"public-music","prompt":"guitar","custom":true,"max_mode":true}`))
			request.Header.Set("Authorization", "Bearer ses_dev")
			request.Header.Set("X-Api-Key", "caller-fixture")
			request.Header.Set("Idempotency-Key", idempotency)
			out := httptest.NewRecorder()
			gw.ServeHTTP(out, request)
			if out.Code != tt.wantCode || !strings.Contains(out.Body.String(), `"status":"`+tt.wantPublicStatus+`"`) ||
				!strings.Contains(out.Body.String(), `"object":"music.task"`) || strings.Contains(out.Body.String(), "provider-music") ||
				out.Header().Get("X-Newnoa-Model-Category") != "text" {
				t.Fatalf("got %d %s with %v", out.Code, out.Body, out.Header())
			}
			select {
			case body := <-reports:
				if body["status"] != tt.wantReport || body["permit"] != "permit-fixture" ||
					(tt.wantReport == "submitted") != (body["upstreamId"] == "provider-music") {
					t.Fatalf("wrong outcome %v", body)
				}
			default:
				t.Fatal("supplier outcome was not delivered")
			}
		})
	}
}
