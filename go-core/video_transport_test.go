package main

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
)

// Both Core entry points cross real TLS gRPC to the Go Server. Only the Java and supplier endpoints are fixtures.
func TestVideoCorePublicAndLocalThroughRealGateway(t *testing.T) {
	if _, err := os.Stat(filepath.Join("..", "newnoa-maas-server", "gateway", "go.mod")); os.IsNotExist(err) {
		t.Skip("requires sibling Go Server")
	}
	const internal = "video-fixture-internal-secret-at-least-32"
	const id = "a5602a00-d939-48c1-a9c5-07fb46d4555c"
	const owner = "test_key_video_fixture"
	const model = "doubao-seedance-2.0"
	dir, bind, ca := gatewayFixtureAddress(t)
	origin := "https://" + bind
	var providerPosts, accepted, admissions, downloads, publicReads, privateReads atomic.Int32
	supplier := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer private-supplier-key" {
			t.Error("incorrect supplier credential")
		}
		switch r.URL.Path {
		case "/v1/videos":
			providerPosts.Add(1)
			var body map[string]any
			json.NewDecoder(r.Body).Decode(&body)
			if r.Method != "POST" || body["model"] != model || body["resolution"] != "4k" || body["duration"] != float64(4) {
				t.Error("wrong submitted video")
			}
			io.WriteString(w, `{"id":"supplier_task","status":"queued"}`)
		case "/v1/videos/supplier_task/content":
			downloads.Add(1)
			w.Header().Set("Content-Type", "video/mp4")
			io.WriteString(w, "fixture video bytes")
		default:
			t.Errorf("unexpected supplier call %s", r.URL.Path)
			http.NotFound(w, r)
		}
	}))
	defer supplier.Close()
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		var b map[string]any
		if r.Method == "POST" {
			json.NewDecoder(r.Body).Decode(&b)
		}
		switch r.URL.Path {
		case "/ready":
			io.WriteString(w, `{"ready":true}`)
		case "/api/v1/gateways":
			json.NewEncoder(w).Encode([]map[string]any{{"id": "public-proof-node", "address": origin, "trustedCa": ca, "transport": "grpc"}})
		case "/api/v1/internal/public/authorize":
			io.WriteString(w, `{"hosted":false}`)
		case "/api/v1/internal/authorize":
			if b["secret"] != owner || b["model"] != model {
				t.Error("authorization identity")
			}
			json.NewEncoder(w).Encode(map[string]any{"model": model, "deploymentId": id, "revision": 1, "inferencePath": "/v1/videos"})
		case "/api/v1/internal/dispatches":
			if b["idempotencyKey"] != "same-video" {
				t.Error("lost client idempotency key")
			}
			if admissions.Add(1) == 2 {
				if b["session"] != "ses_local_owner" {
					t.Error("lost local caller binding")
				}
				json.NewEncoder(w).Encode(map[string]any{"requestId": id, "replayed": true, "status": "succeeded"})
				return
			}
			if b["secret"] != owner || b["videoOutputSeconds"] != float64(4) || b["videoResolution"] != "4k" {
				t.Error("admission scope")
			}
			json.NewEncoder(w).Encode(map[string]any{"requestId": id, "permit": "permit", "endpoint": supplier.URL, "apiKey": "initial", "pooledCredential": true, "modelType": "video", "deploymentId": id, "revision": 1, "model": model, "executionTimeoutSeconds": 300})
		case "/api/v1/internal/dispatches/" + id + "/consume":
			json.NewEncoder(w).Encode(map[string]any{"endpoint": supplier.URL, "apiKey": "private-supplier-key"})
		case "/api/v1/internal/video/" + id + "/report":
			if b["permit"] != "permit" || b["upstreamId"] != "supplier_task" {
				t.Error("invalid receipt")
			}
			accepted.Add(1)
			io.WriteString(w, "{}")
		case "/api/v1/internal/video/" + id + "/resolve":
			if b["secret"] != owner || b["gatewayId"] != "public-proof-node" {
				http.Error(w, "not found", 404)
				return
			}
			if b["session"] == nil {
				publicReads.Add(1)
			} else if b["session"] == "ses_local_owner" {
				privateReads.Add(1)
			} else {
				t.Error("wrong session")
			}
			json.NewEncoder(w).Encode(map[string]any{"requestId": id, "status": "succeeded", "upstreamId": "supplier_task", "endpoint": supplier.URL, "apiKey": "private-supplier-key"})
		case "/api/v1/internal/video/pending":
			io.WriteString(w, "[]")
		default:
			io.WriteString(w, "{}")
		}
	}))
	defer api.Close()
	launchFixtureGateway(t, dir, bind, ca, internal, api.URL)
	pub := &core{control: api.URL, gateway: origin, gatewaySelector: newGatewaySelector(api.URL)}
	handler, err := pub.publicProxyHandler(publicTestSecret, internal)
	if err != nil {
		t.Fatal(err)
	}
	defer pub.publicSVGCancel()
	local := fixedGatewayTestCore(t.TempDir(), origin)
	local.control = api.URL
	local.gatewaySelector = newGatewaySelector(api.URL)
	defer local.shutdown()
	if err := local.bindStartupPort(availableProxyPort(t)); err != nil {
		t.Fatal(err)
	}
	local.setProxySession("ses_local_owner")
	const body = `{"model":"doubao-seedance-2.0","prompt":"fixture","duration":4,"resolution":"4k"}`
	for _, mode := range []string{"public", "local"} {
		for _, check := range []struct {
			method, path, body, key string
			code                    int
			want                    string
		}{
			{"POST", "/v1/videos", body, owner, 202, id}, {"GET", "/v1/videos/" + id, "", owner, 200, "completed"},
			{"GET", "/v1/videos/" + id + "/content", "", "another_key_video_fixture", 404, ""},
			{"GET", "/v1/videos/" + id + "/content", "", owner, 200, "fixture video bytes"},
		} {
			req, err := http.NewRequest(check.method, local.proxyBaseURL()+check.path, strings.NewReader(check.body))
			if err != nil {
				t.Fatal(err)
			}
			req.Header.Set("Authorization", "Bearer "+check.key)
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Idempotency-Key", "same-video")
			var res *http.Response
			if mode == "public" {
				req.Header.Set("X-Newnoa-Public-Proxy", publicTestSecret)
				req.Header.Set("X-Newnoa-Caller-IP", "203.0.113.9")
				w := httptest.NewRecorder()
				handler.ServeHTTP(w, req)
				res = w.Result()
			} else {
				res, err = http.DefaultClient.Do(req)
				if err != nil {
					t.Fatal(err)
				}
			}
			raw, err := io.ReadAll(res.Body)
			res.Body.Close()
			wantCode := check.code
			if mode == "local" && check.method == "POST" {
				wantCode = 200
			}
			if err != nil || res.StatusCode != wantCode || !strings.Contains(string(raw), check.want) || strings.Contains(string(raw), "supplier_task") {
				t.Fatalf("%s %s %s: %d %q %v", mode, check.method, check.path, res.StatusCode, raw, err)
			}
		}
	}
	if admissions.Load() != 2 || providerPosts.Load() != 1 || accepted.Load() != 1 || downloads.Load() != 2 || publicReads.Load() != 2 || privateReads.Load() != 2 {
		t.Fatalf("posts=%d reports=%d downloads=%d publicReads=%d privateReads=%d", providerPosts.Load(), accepted.Load(), downloads.Load(), publicReads.Load(), privateReads.Load())
	}
}
