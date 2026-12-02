package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

const mediaFixtureID = "8a43574e-69f8-40fb-81eb-86deb68f98ad"

func TestMusicTaskReadsStatusAndStoredAudio(t *testing.T) {
	const taskPath = "/v1/music/tasks/" + mediaFixtureID
	const apiPath = "/api/v1/internal/music/" + mediaFixtureID
	tests := []struct {
		name, method, path, status, mediaType string
		storedCode, wantCode                  int
		wantBody                              string
	}{
		{"running task", "GET", taskPath, "executing", "", 0, 200, `"status":"in_progress"`},
		{"result pending", "GET", taskPath + "/content", "running", "", 0, 409, "Music result unavailable"},
		{"completed status", "GET", taskPath, "completed", "", 0, 200, `"status":"completed"`},
		{"completed result", "GET", taskPath + "/content", "succeeded", "", 0, 200, `"url":"` + taskPath + `/content?index=0"`},
		{"stored audio", "GET", taskPath + "/content?index=2", "", "audio/mpeg; name=fixture", 200, 200, "audio fixture"},
		{"storage missing", "GET", taskPath + "/content?index=2", "", "", 404, 404, "Not Found"},
		{"storage unavailable", "GET", taskPath + "/content?index=2", "", "", 503, 503, "Stored audio unavailable"},
		{"unsupported storage type", "GET", taskPath + "/content?index=2", "", "text/plain", 200, 502, "Invalid stored audio"},
		{"invalid result method", "POST", taskPath + "/content", "", "", 0, 400, "Expected a GET"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var params struct {
					Secret string
					Index  int
				}
				if r.Header.Get("Authorization") != "Bearer internal-fixture" ||
					json.NewDecoder(r.Body).Decode(&params) != nil || params.Secret != "caller-fixture" {
					t.Error("control request lost caller identity")
				}
				switch r.URL.Path {
				case apiPath + "/resolve":
					json.NewEncoder(w).Encode(musicJob{
						videoJob:  videoJob{ID: mediaFixtureID, Status: tt.status},
						Operation: "music",
						Tracks: []musicTrack{
							{Index: 0, Title: "Song", Lyrics: "Verse", HasAudio: true},
							{Index: 1, Title: "Text only", Lyrics: "Second verse"},
						},
					})
				case apiPath + "/content":
					if params.Index != 2 {
						t.Errorf("storage index = %d, want 2", params.Index)
					}
					w.Header().Set("Content-Type", tt.mediaType)
					w.WriteHeader(tt.storedCode)
					if tt.storedCode == http.StatusOK {
						io.WriteString(w, "audio fixture")
					}
				default:
					t.Errorf("unexpected control request %s", r.URL.Path)
					http.NotFound(w, r)
				}
			}))
			t.Cleanup(api.Close)

			gw := newGateway(api.URL, "internal-fixture", "test-gateway", nil)
			request := httptest.NewRequest(tt.method, tt.path, nil)
			request.Header.Set("Authorization", "Bearer ses_dev")
			request.Header.Set("X-Api-Key", "caller-fixture")
			out := httptest.NewRecorder()
			gw.ServeHTTP(out, request)
			if out.Code != tt.wantCode || !strings.Contains(out.Body.String(), tt.wantBody) {
				t.Fatalf("got %d %s, want %d with %q", out.Code, out.Body, tt.wantCode, tt.wantBody)
			}
			if tt.name == "completed result" && (!strings.Contains(out.Body.String(), `"text":"Verse"`) ||
				strings.Contains(out.Body.String(), "index=1")) {
				t.Fatalf("lyrics or playable asset set changed: %s", out.Body)
			}
			if tt.name == "stored audio" && (out.Body.String() != tt.wantBody || out.Header().Get("Content-Type") != "audio/mpeg" ||
				out.Header().Get("Cache-Control") != "private, no-store" || out.Header().Get("Content-Length") != "13") {
				t.Fatalf("unexpected stored audio response %s with %v", out.Body, out.Header())
			}
		})
	}
}

func TestMediaPollingReportsProviderOutcomes(t *testing.T) {
	tests := []struct {
		kind, providerStatus, wantStatus string
	}{
		{"music", "processing", "running"},
		{"music", "cancelled", "failed"},
		{"video", "in_progress", "running"},
		{"video", "expired", "failed"},
	}
	for _, tt := range tests {
		t.Run(tt.kind+"/"+tt.providerStatus, func(t *testing.T) {
			const supplierID = "provider-job"
			supplierPath := "/v1/videos/" + supplierID
			if tt.kind == "music" {
				supplierPath = "/v1/music/tasks/" + supplierID
			}
			supplier := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != supplierPath || r.Method != http.MethodGet || r.Header.Get("Authorization") != "Bearer supplier-fixture" {
					t.Errorf("unexpected provider request %s %s", r.Method, r.URL.Path)
				}
				fmt.Fprintf(w, `{"id":%q,"status":%q}`, supplierID, tt.providerStatus)
			}))
			t.Cleanup(supplier.Close)

			type report struct {
				Status, ReportToken, UpstreamID string
			}
			reports := make(chan report, 1)
			controlPath := "/api/v1/internal/" + tt.kind
			job := videoJob{ID: mediaFixtureID, Status: "submitted", UpstreamID: supplierID,
				Endpoint: supplier.URL, ReportToken: "report-fixture", Key: "supplier-fixture"}
			api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case controlPath + "/pending":
					if tt.kind == "music" {
						json.NewEncoder(w).Encode([]musicJob{{videoJob: job, Operation: "music"}})
					} else {
						json.NewEncoder(w).Encode([]videoJob{job})
					}
				case controlPath + "/" + mediaFixtureID + "/report":
					var body report
					if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
						t.Error(err)
					}
					io.WriteString(w, "{}")
					reports <- body
				default:
					t.Errorf("unexpected control request %s", r.URL.Path)
					http.NotFound(w, r)
				}
			}))
			t.Cleanup(api.Close)

			gw := gateway{id: "test-gateway", api: api.URL, token: "internal-fixture", client: api.Client(), egress: supplier.Client()}
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			done := make(chan struct{})
			go func() {
				defer close(done)
				if tt.kind == "music" {
					gw.pollMusicJobs(ctx)
				} else {
					gw.pollVideoJobs(ctx)
				}
			}()
			select {
			case actual := <-reports:
				if want := (report{Status: tt.wantStatus, ReportToken: "report-fixture", UpstreamID: supplierID}); actual != want {
					t.Errorf("reported %+v, want %+v", actual, want)
				}
			case <-ctx.Done():
				t.Error("poller did not report supplier status")
			}
			cancel()
			<-done
		})
	}
}
