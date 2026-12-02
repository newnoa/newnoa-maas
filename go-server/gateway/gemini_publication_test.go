package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	peernet "github.com/newnoa/newnoa-maas/go-server/network"
)

const nativeGeminiPublicationWirePath = "/v1beta/models/gemini-fixture:generateContent"

const nativeGeminiPublicationReply = `{"candidates":[{"finishReason":"STOP","content":{"role":"model","parts":[{"text":"OK"}]}}],"usageMetadata":{"promptTokenCount":4,"candidatesTokenCount":1}}`

func TestNativeGeminiPublicationUsesScopedKeyAndStableModelPath(t *testing.T) {
	calls := 0
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		if r.Method != http.MethodPost || r.URL.Path != "/tenant"+nativeGeminiPublicationWirePath || r.URL.RawQuery != "" ||
			r.Header.Get("X-Goog-Api-Key") != "fixture-google-key" || r.Header.Get("Authorization") != "" || r.Header.Get("X-Api-Key") != "" {
			t.Errorf("unexpected publication request: %s %s", r.Method, r.URL)
		}
		var body struct {
			Model    string
			Contents []struct {
				Role  string
				Parts []struct{ Text string }
			}
			GenerationConfig struct{ MaxOutputTokens int }
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.Model != "" ||
			len(body.Contents) != 1 || body.Contents[0].Role != "user" || len(body.Contents[0].Parts) != 1 ||
			body.Contents[0].Parts[0].Text == "" || body.GenerationConfig.MaxOutputTokens != 64 {
			t.Error("unexpected native Gemini publication body")
		}
		_, _ = io.WriteString(w, nativeGeminiPublicationReply)
	}))
	defer s.Close()
	g := newGateway("", "internal", "gateway", []string{"127.0.0.1"})
	result := g.checkModel(context.Background(), modelCheck{Endpoint: s.URL + "/tenant/v1beta/models", Model: "models/gemini-fixture",
		Credential: "fixture-google-key", Kind: "publication", Path: peernet.GeminiModelsPath})
	if result.Status != "succeeded" || calls != 1 {
		t.Fatalf("native publication=%#v, calls=%d", result, calls)
	}
}

func TestNativeGeminiModelCheckKeepsHealthReadOnly(t *testing.T) {
	calls := 0
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		if r.Method != http.MethodGet || r.URL.Path != "/tenant/v1/models" ||
			r.Header.Get("X-Goog-Api-Key") != "" || r.Header.Get("Authorization") != "Bearer fixture-catalog-key" {
			t.Errorf("health changed its catalog contract: %s %s", r.Method, r.URL)
		}
		data, _ := io.ReadAll(r.Body)
		if len(data) != 0 {
			t.Error("health must not send a body")
		}
		_, _ = io.WriteString(w, `{"data":[{"id":"gemini-fixture"}]}`)
	}))
	defer s.Close()
	g := newGateway("", "internal", "gateway", []string{"127.0.0.1"})
	job := modelCheck{Endpoint: s.URL + "/tenant/v1beta", Model: "gemini-fixture",
		Credential: "fixture-catalog-key", Kind: "health", Path: peernet.GeminiModelsPath}
	if result := g.checkModel(context.Background(), job); result.Status != "succeeded" || calls != 1 {
		t.Fatalf("catalog failed: %#v, calls=%d", result, calls)
	}
	job.Kind = "benchmark"
	if result := g.checkModel(context.Background(), job); result.Status == "succeeded" || calls != 1 {
		t.Fatalf("benchmark issued a native publication request: %#v, calls=%d", result, calls)
	}
}

func TestNativeGeminiNodePublicationBindsWirePathAndNoUpstreamKey(t *testing.T) {
	t.Setenv("NEWNOA_FRP_OWNER_ID", "owner-fixture")
	const jobID = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
	const nodeID = "bbbbbbbb-cccc-dddd-eeee-ffffffffffff"
	var prepares, executes int
	var digest string
	owner := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		executes++
		raw, _ := io.ReadAll(r.Body)
		want := sha256.Sum256(append([]byte("POST "+nativeGeminiPublicationWirePath+"\n"), raw...))
		if r.URL.Path != "/tunnels/"+nodeID+"/3/publication-probe"+nativeGeminiPublicationWirePath || digest != hex.EncodeToString(want[:]) ||
			r.Header.Get("Authorization") != "Bearer internal-platform" || r.Header.Get("X-Goog-Api-Key") != "" ||
			r.Header.Get("X-Newnoa-Permit") != "pubprobe_fixture" || r.Header.Get("X-Newnoa-Request") != jobID ||
			r.Header.Get("X-Newnoa-Gateway") != "probe-gateway" {
			t.Error("node publication lost permit binding or leaked upstream key")
		}
		w.Header().Set("X-Newnoa-Probe-Upstream", "1")
		_, _ = io.WriteString(w, nativeGeminiPublicationReply)
	}))
	defer owner.Close()
	t.Setenv("NEWNOA_FRP_OWNER_ORIGIN", owner.URL)
	control := meterFixtureServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		prepares++
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		if r.URL.Path != "/api/v1/internal/publication-checks/"+jobID+"/prepare" ||
			body["inferencePath"] != peernet.GeminiModelsPath || body["httpMethod"] != "POST" {
			t.Error("node publication used incorrect permit route or scope")
		}
		digest, _ = body["bodyDigest"].(string)
		_, _ = io.WriteString(w, `{"permit":"pubprobe_fixture"}`)
	}))
	defer control.Close()
	g := newGateway(control.URL, "internal-platform", "probe-gateway", nil)
	job := modelCheck{ID: jobID, Kind: "publication", Model: "gemini-fixture", Path: peernet.GeminiModelsPath,
		NodeID: nodeID, OwnerID: "owner-fixture", Epoch: 3, Credential: "must-not-reach-owner",
		ProbeRoute: owner.URL + "/tunnels/" + nodeID + "/3/publication-probe"}
	if result := g.checkModel(context.Background(), job); result.Status != "succeeded" || prepares != 1 || executes != 1 {
		t.Fatalf("node publication %#v, prepare %d, executions %d", result, prepares, executes)
	}
}

func TestNativeGeminiPublicationRequiresFinishAndActualTokenEvidence(t *testing.T) {
	job := modelCheck{Kind: "publication", Path: peernet.GeminiModelsPath}
	for _, tc := range []struct {
		raw  string
		want bool
	}{
		{nativeGeminiPublicationReply, true},
		{`{"candidates":[{"finishReason":"MAX_TOKENS"}],"usageMetadata":{"promptTokenCount":3,"candidatesTokenCount":0,"thoughtsTokenCount":64}}`, true},
		{`{"candidates":[{"finishReason":"STOP"}],"usageMetadata":{"promptTokenCount":3,"candidatesTokenCount":1}}`, false},
		{strings.Replace(nativeGeminiPublicationReply, "STOP", "SAFETY", 1), false},
		{strings.Replace(nativeGeminiPublicationReply, "STOP", "FINISH_REASON_UNSPECIFIED", 1), false},
		{strings.Replace(nativeGeminiPublicationReply, `"promptTokenCount":4`, `"promptTokenCount":-1`, 1), false},
		{strings.Replace(nativeGeminiPublicationReply, `,"usageMetadata":{"promptTokenCount":4,"candidatesTokenCount":1}`, "", 1), false},
	} {
		if validModelHealth(job, []byte(tc.raw)) != tc.want {
			t.Errorf("native publication result mismatch for %s", tc.raw)
		}
	}
}
