package main

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestOwnerGeminiRoutesUseBoundServingLease(t *testing.T) {
	const node = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
	const jsonBody = `{"contents":[{"parts":[{"text":"fixture"}]}]}`
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var request struct {
			NodeID  string
			Epoch   int
			Purpose string
		}
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil || request.NodeID != node || request.Epoch != 3 ||
			request.Purpose != "serving" || r.URL.Path != "/api/v1/internal/frp/owner-a/route" {
			t.Error("native Gemini owner widened node lease")
		}
		_, _ = io.WriteString(w, `{"port":21001}`)
	}))
	defer api.Close()
	o := newOwner("owner-a", api.URL, "internal-fixture")
	for _, tc := range []struct {
		target, permit      string
		endpoint, execution bool
	}{
		{"/v1beta/models/gemini-fixture:generateContent", "permit_fixture", true, true},
		{"/v1beta/models/gemini-fixture:streamGenerateContent?alt=sse", "permit_fixture", true, true},
		{"/publication-probe/v1beta/models/gemini-fixture:generateContent", "pubprobe_fixture", true, false},
		{"/publication-probe/v1beta/models/gemini-fixture:streamGenerateContent?alt=sse", "pubprobe_fixture", false, false},
		{"/publication-probe/v1beta/models/gemini-fixture:generateContent?", "pubprobe_fixture", false, false},
		{"/probe/v1beta/models/gemini-fixture:generateContent", "probe_fixture", false, false},
		{"/evaluation/v1beta/models/gemini-fixture:generateContent", "permit_fixture", false, false},
		{"/v1beta/models/bad%2Fmodel:generateContent", "permit_fixture", false, false},
		{"/v1beta/models/gemini-fixture:generateContent?key=fixture", "permit_fixture", false, false},
	} {
		t.Run(tc.target, func(t *testing.T) {
			calls := 0
			o.upstream.Transport = embeddingTransport(func(r *http.Request) (*http.Response, error) {
				calls++
				body, _ := io.ReadAll(r.Body)
				if r.URL.Host != "127.0.0.1:21001" || r.URL.RequestURI() != tc.target || string(body) != jsonBody ||
					r.Header.Get("Authorization") != "" || r.Header.Get("X-Goog-Api-Key") != "" || r.Header.Get("X-Api-Key") != "" ||
					r.Header.Get("X-Newnoa-Permit") != tc.permit || r.Header.Get("X-Newnoa-Epoch") != "3" || r.GetBody != nil ||
					(r.Context().Value(ownerExecutionContextKey{}) == true) != tc.execution {
					t.Error("native Gemini owner forwarded an invalid request")
				}
				return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"X-Newnoa-Probe-Upstream": {"1"}}, Body: io.NopCloser(strings.NewReader(`{}`))}, nil
			})
			r := httptest.NewRequest(http.MethodPost, "/tunnels/"+node+"/3"+tc.target, strings.NewReader(jsonBody))
			r.Header.Set("Authorization", "Bearer internal-fixture")
			r.Header.Set("X-Goog-Api-Key", "incoming-fixture-key")
			r.Header.Set("X-Api-Key", "incoming-fixture-key")
			r.Header.Set("X-Newnoa-Permit", tc.permit)
			w := httptest.NewRecorder()
			o.ServeHTTP(w, r)
			if tc.endpoint && (w.Code != 200 || calls != 1) || !tc.endpoint && (w.Code != 404 || calls != 0) {
				t.Fatalf("unexpected status %d, calls=%d", w.Code, calls)
			}
			if tc.endpoint && !tc.execution && w.Header().Get("X-Newnoa-Probe-Upstream") != "1" {
				t.Fatal("publication evidence marker lost")
			}
		})
	}
}
