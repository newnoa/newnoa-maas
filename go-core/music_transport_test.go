package main

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
)

// Verify both caller modes across TLS/gRPC, including the index in the signed GET.
func TestMusicCorePublicAndLocalThroughRealGateway(t *testing.T) {
	if _, err := os.Stat("../newnoa-maas-server/gateway/go.mod"); os.IsNotExist(err) {
		t.Skip("requires sibling Go Server")
	}
	const token = "music-fixture-control-secret-more-than-32"
	const key = "test_key_music_fixture"
	const id = "a5602a00-d939-48c1-a9c5-07fb46d4555c"
	const path = "/v1/music/tasks/" + id
	var posts, admissions, reports atomic.Int32
	supplier := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "POST" || r.URL.Path != "/v1/music/generations" || r.Header.Get("Authorization") != "Bearer supplier-key" || r.Header.Get("Idempotency-Key") != id {
			t.Error("bad supplier binding")
		}
		posts.Add(1)
		io.WriteString(w, `{"task_id":"private-task","url":"https://private.invalid"}`)
	}))
	defer supplier.Close()
	dir, bind, ca := gatewayFixtureAddress(t)
	origin := "https://" + bind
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
			json.NewEncoder(w).Encode(map[string]any{"model": "Suno", "deploymentId": id, "revision": 1, "inferencePath": "/v1/music/generations"})
		case "/api/v1/internal/dispatches":
			if b["secret"] != key || b["musicOperation"] != "music" || b["musicMaxMode"] != true || b["idempotencyKey"] != "same-song" {
				t.Errorf("admission binding")
			}
			if admissions.Add(1) == 2 {
				if b["session"] != "ses_local_owner" {
					t.Error("missing caller session")
				}
				json.NewEncoder(w).Encode(map[string]any{"requestId": id, "status": "succeeded", "replayed": true})
			} else {
				json.NewEncoder(w).Encode(map[string]any{"requestId": id, "permit": "permit", "model": "Suno", "revision": 1, "deploymentId": id, "modelType": "music", "pooledCredential": true, "apiKey": "initial", "executionTimeoutSeconds": 300})
			}
		case "/api/v1/internal/dispatches/" + id + "/consume":
			json.NewEncoder(w).Encode(map[string]string{"endpoint": supplier.URL, "apiKey": "supplier-key"})
		case "/api/v1/internal/music/" + id + "/report":
			if b["upstreamId"] != "private-task" || b["permit"] != "permit" {
				t.Error("receipt binding")
			}
			reports.Add(1)
			io.WriteString(w, "{}")
		case "/api/v1/internal/music/" + id + "/resolve", "/api/v1/internal/music/" + id + "/content":
			if b["secret"] != key {
				http.Error(w, "private provider detail", 404)
				return
			}
			if strings.HasSuffix(r.URL.Path, "/content") {
				if b["index"] != float64(1) {
					t.Error("audio index")
				}
				w.Header().Set("Content-Type", "audio/mpeg")
				io.WriteString(w, "STORED-AUDIO")
			} else {
				json.NewEncoder(w).Encode(map[string]any{"requestId": id, "status": "succeeded", "musicOperation": "music", "tracks": []map[string]any{{"index": 1, "title": "fixture", "lyrics": "hello", "hasAudio": true}}, "upstreamId": "private-task", "endpoint": "https://private.invalid"})
			}
		case "/api/v1/internal/video/pending", "/api/v1/internal/music/pending":
			io.WriteString(w, "[]")
		default:
			io.WriteString(w, "{}")
		}
	}))
	defer api.Close()
	launchFixtureGateway(t, dir, bind, ca, token, api.URL)
	pub := &core{control: api.URL, gateway: origin, gatewaySelector: newGatewaySelector(api.URL)}
	public, err := pub.publicProxyHandler(publicTestSecret, token)
	if err != nil {
		t.Fatal(err)
	}
	defer pub.publicSVGCancel()
	local := fixedGatewayTestCore(t.TempDir(), origin)
	defer local.shutdown()
	local.control = api.URL
	local.gatewaySelector = newGatewaySelector(api.URL)
	if err := local.bindStartupPort(availableProxyPort(t)); err != nil {
		t.Fatal(err)
	}
	local.setProxySession("ses_local_owner")
	for _, localCall := range []bool{false, true} {
		submitStatus := 202
		if localCall {
			submitStatus = 200
		}
		for _, c := range []struct {
			path, body, key, want string
			status                int
		}{
			{"/v1/music/generations", `{"model":"Suno","custom":true,"instrumental":true,"max_mode":true}`, key, id, submitStatus},
			{path, "", key, `"status":"completed"`, 200},
			{path + "/content", "", key, "/content?index=1", 200},
			{path + "/content?index=1", "", key, "STORED-AUDIO", 200},
			{path + "/content?index=1", "", "different_music_caller", "", 404},
		} {
			method := "GET"
			if c.body != "" {
				method = "POST"
			}
			req, err := http.NewRequest(method, local.proxyBaseURL()+c.path, strings.NewReader(c.body))
			if err != nil {
				t.Fatal(err)
			}
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Authorization", "Bearer "+c.key)
			req.Header.Set("Idempotency-Key", "same-song")
			var res *http.Response
			if localCall {
				res, err = http.DefaultClient.Do(req)
				if err != nil {
					t.Fatal(err)
				}
			} else {
				req.Header.Set("X-Newnoa-Public-Proxy", publicTestSecret)
				req.Header.Set("X-Newnoa-Caller-IP", "203.0.113.1")
				w := httptest.NewRecorder()
				public.ServeHTTP(w, req)
				res = w.Result()
			}
			raw, err := io.ReadAll(res.Body)
			res.Body.Close()
			if err != nil || res.StatusCode != c.status || !strings.Contains(string(raw), c.want) || strings.Contains(string(raw), "private") {
				t.Fatalf("local=%v %s: %d %s %v", localCall, c.path, res.StatusCode, raw, err)
			}
		}
	}
	if posts.Load() != 1 || reports.Load() != 1 || admissions.Load() != 2 {
		t.Fatal("submission was lost or repeated")
	}
}
