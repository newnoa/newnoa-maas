package main

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

func TestConnectorBindsGeminiPathQueryAndUpstreamKey(t *testing.T) {
	const target = "/v1beta/models/authorized-model:streamGenerateContent?alt=sse"
	const body = `{"contents":[{"parts":[{"text":"hello"}]}]}`
	var executed atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		executed.Add(1)
		raw, _ := io.ReadAll(r.Body)
		if r.URL.RequestURI() != target || string(raw) != body ||
			r.Header.Get("X-Goog-Api-Key") != "fixture-upstream" || r.Header.Get("Authorization") != "" ||
			r.Header.Get("X-Newnoa-Permit") != "" {
			t.Error("execution URI, body or authentication changed")
		}
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, "data: {\"candidates\":[{\"finishReason\":\"STOP\"}]}\n\n")
	}))
	defer upstream.Close()
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var claim map[string]any
		if json.NewDecoder(r.Body).Decode(&claim) != nil || claim["bodyDigest"] != hash([]byte("POST "+target+"\n"+body)) {
			w.WriteHeader(http.StatusConflict)
			return
		}
		json.NewEncoder(w).Encode(map[string]any{
			"endpoint": upstream.URL + "/v1beta", "model": "models/authorized-model",
			"apiKey": "fixture-upstream", "inferencePath": "/v1beta/models",
		})
	}))
	defer api.Close()
	node := &connector{control: api.URL, purpose: "serving", credential: "node_test", client: api.Client(), upstream: upstream.Client()}
	for _, test := range []struct {
		uri  string
		code int
	}{
		{target, http.StatusOK},
		{strings.Replace(target, "authorized-model", "other-model", 1), http.StatusConflict},
		{target + "&alt=sse", http.StatusNotFound},
	} {
		r := httptest.NewRequest(http.MethodPost, test.uri, strings.NewReader(body))
		r.Header.Set("X-Newnoa-Request", "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee")
		r.Header.Set("X-Newnoa-Permit", "permit_test")
		r.Header.Set("X-Newnoa-Gateway", "gateway-a")
		r.Header.Set("X-Newnoa-Epoch", "4")
		r.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		node.ServeHTTP(w, r)
		if w.Code != test.code {
			t.Errorf("%s: got %d want %d: %s", test.uri, w.Code, test.code, w.Body.String())
		}
	}
	if executed.Load() != 1 {
		t.Fatalf("executed %d requests, want 1", executed.Load())
	}
}
