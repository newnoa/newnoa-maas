package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestVideoSubmitSettleAndContent(t *testing.T) {
	t.Setenv("NEWNOA_VIDEO_RECEIPT_DIR", filepath.Join(t.TempDir(), "receipts"))
	const id = "8a43574e-69f8-40fb-81eb-86deb68f98ad"
	const upstreamID = "task_sample"
	const keyID = "d55712f3-d344-4aea-90f3-2a8460585fe3"
	const storageID = "925f6cfa-7f46-4910-b232-2e4eff731714"
	var captured map[string]any
	historyUploads := 0
	replay := false
	submitted, completed, downloaded := 0, false, false
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer frozen-key" {
			t.Error("did not use consumed credential")
		}
		switch r.URL.Path {
		case "/v1/videos":
			submitted++
			var v videoInput
			json.NewDecoder(r.Body).Decode(&v)
			if v.Model != "doubao-seedance-2.5" || v.Duration != 4 || v.Resolution != "480p" || r.Header.Get("Idempotency-Key") != id {
				t.Errorf("wrong submission %+v", v)
			}
			w.Write([]byte(`{"id":"task_sample","status":"submitted"}`))
		case "/v1/videos/task_sample":
			w.Write([]byte(`{"id":"task_sample","status":"completed","billing":{"cost_usd":0.346848,"settled":true}}`))
		case "/v1/videos/task_sample/content":
			downloaded = true
			w.Header().Set("Content-Type", "video/mp4")
			w.Write([]byte("test mp4"))
		default:
			t.Error(r.URL.Path)
			http.NotFound(w, r)
		}
	}))
	defer upstream.Close()
	var job videoJob
	reportUnavailable := true
	submissionsRecorded := 0
	control := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		json.NewDecoder(r.Body).Decode(&body)
		switch strings.TrimPrefix(r.URL.Path, "/api/v1/internal") {
		case "/authorize":
			json.NewEncoder(w).Encode(map[string]any{"model": "doubao-seedance-2.5", "inferencePath": "/v1/videos", "deploymentId": id, "revision": 1, "history": map[string]any{"enabled": true, "keyId": keyID}})
		case "/api/v1/client/history/policy":
			if r.Header.Get("Authorization") != "Bearer owner" || body["requestId"] != id {
				t.Error("history policy did not use caller and platform request")
			}
			json.NewEncoder(w).Encode(map[string]string{"mode": "cloud", "id": storageID})
		case "/api/v1/client/history":
			historyUploads++
			captured = historyTestRecord(t, body)
			json.NewEncoder(w).Encode(map[string]bool{"saved": true})
		case "/dispatches":
			if replay {
				json.NewEncoder(w).Encode(dispatchResult{ID: id, Replayed: true, Status: "succeeded"})
				return
			}
			if body["videoOutputSeconds"] != float64(4) || body["videoResolution"] != "480p" || body["videoHasReference"] != false {
				t.Error("missing billing bounds")
			}
			json.NewEncoder(w).Encode(dispatchResult{admissionState: admissionState{ExecutionTimeoutSeconds: json.RawMessage("300")}, ID: id, Permit: "permit", Endpoint: upstream.URL, Key: "prior-key", PooledCredential: true, ModelType: "video", Model: "doubao-seedance-2.5", DeploymentID: id, Revision: 1})
		case "/dispatches/" + id + "/consume":
			json.NewEncoder(w).Encode(map[string]string{"endpoint": upstream.URL + "/v1/videos", "apiKey": "frozen-key"})
		case "/video/" + id + "/report":
			if reportUnavailable {
				http.Error(w, "unavailable", 503)
				return
			}
			if body["upstreamId"] != upstreamID {
				t.Error("missing upstream id")
			}
			if body["status"] == "submitted" {
				submissionsRecorded++
				job = videoJob{ID: id, Status: "executing", UpstreamID: upstreamID, Endpoint: upstream.URL, Key: "frozen-key", ReportToken: "report", Resolution: "480p", Seconds: 4}
			} else if body["status"] == "succeeded" && body["billingSettled"] == true && body["billingCostUsd"] == "0.346848" && body["videoOutputSeconds"] == float64(4) {
				completed = true
				job.Status = "succeeded"
			} else {
				t.Error("missing terminal evidence")
			}
			w.Write([]byte("{}"))
		case "/video/" + id + "/resolve":
			if body["secret"] != "owner" {
				http.Error(w, "Not found", 404)
				return
			}
			json.NewEncoder(w).Encode(job)
		default:
			t.Error(r.URL.Path)
			http.NotFound(w, r)
		}
	}))
	defer control.Close()
	g := newGateway(control.URL, "internal", "dev", []string{"127.0.0.1"})
	request := func(method, path, body, key string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer ses_dev")
		req.Header.Set("X-Api-Key", key)
		out := httptest.NewRecorder()
		g.ServeHTTP(out, req)
		return out
	}
	raw := `{"model":"seedance-2.5","prompt":"paper boat","duration":4,"resolution":"480p"}`
	if w := request("POST", "/v1/videos", strings.Replace(raw, `"duration":4`, `"duration":1`, 1), "owner"); w.Code != 400 {
		t.Fatal(w.Code)
	}
	if w := request("POST", "/v1/videos", raw, "owner"); w.Code != 202 || !strings.Contains(w.Body.String(), id) || strings.Contains(w.Body.String(), upstreamID) {
		t.Fatal(w.Code, w.Body.String())
	}
	files, err := os.ReadDir(g.videoReceipts)
	if err != nil || len(files) != 1 || files[0].Name() != id+".json" {
		t.Fatalf("missing durable submission receipt: %v %v", files, err)
	}
	reportUnavailable = false
	g = newGateway(control.URL, "internal", "dev", []string{"127.0.0.1"})
	g.replayVideoReceipts(context.Background())
	g.replayVideoReceipts(context.Background())
	files, err = os.ReadDir(g.videoReceipts)
	if err != nil || len(files) != 0 || submitted != 1 || submissionsRecorded != 1 {
		t.Fatalf("lost or duplicated task after restart: reports=%d submits=%d files=%d err=%v", submissionsRecorded, submitted, len(files), err)
	}
	if w := request("GET", "/v1/videos/"+id, "", "owner"); w.Code != 200 || !strings.Contains(w.Body.String(), "in_progress") {
		t.Fatal("read status", w.Code, w.Body.String())
	}
	g.refreshVideo(context.Background(), job)
	if w := request("GET", "/v1/videos/"+id+"/content", "", "another"); w.Code != 404 || downloaded {
		t.Fatal("ownership check", w.Code)
	}
	if w := request("GET", "/v1/videos/"+id+"/content", "", "owner"); w.Code != 200 || w.Body.String() != "test mp4" {
		t.Fatal(w.Code, w.Body.String())
	}
	replay = true
	if w := request("POST", "/v1/videos", raw, "owner"); w.Code != 200 {
		t.Fatal("replayed submission", w.Code)
	}
	if historyUploads != 1 || captured["requestId"] != id || captured["storageId"] != storageID ||
		captured["keyId"] != keyID || captured["protocol"] != "/v1/videos" ||
		captured["modelType"] != "video" || captured["modelCategory"] != "video" ||
		captured["httpStatus"] != float64(http.StatusAccepted) {
		t.Fatalf("missing or incorrect video call history: uploads=%d record=%v", historyUploads, captured)
	}
	var archivedResponse map[string]string
	if err := json.Unmarshal([]byte(captured["response"].(string)), &archivedResponse); err != nil ||
		archivedResponse["id"] != id || archivedResponse["object"] != "video" ||
		strings.Contains(captured["response"].(string), upstreamID) ||
		strings.Contains(captured["response"].(string), "frozen-key") {
		t.Fatalf("history did not preserve the platform-only video response: %v %v", archivedResponse, err)
	}
	if submitted != 1 || !completed || !downloaded {
		t.Fatalf("submit=%d completed=%v download=%v", submitted, completed, downloaded)
	}
}

func TestVideoDownloadAndBillingRequireMatchingProviderEvidence(t *testing.T) {
	const id = "a5602a00-d939-48c1-a9c5-07fb46d4555c"
	job := videoJob{ID: id, UpstreamID: "job_test", ReportToken: "scoped-token", Key: "key", Resolution: "480p", Seconds: 4}
	for _, tc := range []struct {
		name, payload   string
		report, settled bool
	}{
		{"matching", `{"id":"job_test","task_id":"job_test","status":"completed","resolution":"480p","seconds":"4.00","billing":{"settled":true,"cost_usd":"0.346848"}}`, true, true},
		{"conflicting-id", `{"id":"job_test","task_id":"job_other","status":"completed"}`, false, false},
		{"other-duration", `{"id":"job_test","status":"completed","duration":6,"billing":{"settled":true,"cost_usd":0.346848}}`, true, false},
		{"other-resolution", `{"id":"job_test","status":"completed","resolution":"720p","billing":{"settled":true,"cost_usd":0.346848}}`, true, false},
		{"missing-bill", `{"id":"job_test","status":"completed"}`, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			supplier := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.Write([]byte(tc.payload)) }))
			defer supplier.Close()
			calls := 0
			api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var body map[string]any
				json.NewDecoder(r.Body).Decode(&body)
				calls++
				if body["status"] != "succeeded" || (body["billingSettled"] == true) != tc.settled || (body["videoOutputSeconds"] != nil) != tc.settled || body["reportToken"] != job.ReportToken {
					t.Error("incorrect terminal evidence", tc.name)
				}
			}))
			defer api.Close()
			g := newGateway(api.URL, "fixture", "dev", []string{"127.0.0.1"})
			job.Endpoint = supplier.URL
			g.refreshVideo(context.Background(), job)
			if (calls == 1) != tc.report {
				t.Fatal("unexpected report count", calls)
			}
		})
	}
}

func TestUnsentVideoRecoversAmbiguousConsumeWithoutSubmitting(t *testing.T) {
	const id = "a5602a00-d939-48c1-a9c5-07fb46d4555c"
	for _, consumed := range []bool{true, false} {
		finalized := 0
		api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var body map[string]any
			json.NewDecoder(r.Body).Decode(&body)
			if body["gatewayId"] != "node" || body["permit"] != "bound-permit" {
				t.Error("lost permit binding")
			}
			switch r.URL.Path {
			case "/api/v1/internal/video/" + id + "/report":
				if body["status"] != "failed" {
					t.Error("unexpected video report")
				}
				if !consumed {
					w.WriteHeader(409)
					return
				}
			case "/api/v1/internal/requests/" + id + "/finalize":
				if consumed || body["status"] != "cancelled" || body["executionClosed"] != true {
					t.Error("unexpected cancellation")
				}
			default:
				t.Error("unexpected endpoint")
				return
			}
			finalized++
		}))
		g := newGateway(api.URL, "fixture", "node", nil)
		err := g.deliverVideoReceipt(t.Context(), videoReceipt{RequestID: id, GatewayID: "node", Permit: "bound-permit", Status: "not_sent"})
		api.Close()
		if err != nil || finalized != 1 {
			t.Fatal(err, finalized)
		}
	}
}
