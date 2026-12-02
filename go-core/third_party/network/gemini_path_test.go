package network

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestGeminiV1BetaRequest(t *testing.T) {
	tests := []struct {
		method, target string
		want           GeminiRequest
	}{
		{"GET", "/v1beta/models", GeminiRequest{Operation: GeminiListModels}},
		{"GET", "/v1beta/models?pageSize=15&pageToken=cGFnZQ", GeminiRequest{Operation: GeminiListModels, PageSize: 15, PageToken: "cGFnZQ"}},
		{"GET", "/v1beta/models/gpt-test.v2", GeminiRequest{Operation: GeminiGetModel, Model: "gpt-test.v2"}},
		{"POST", "/v1beta/models/claude-test:generateContent", GeminiRequest{Operation: GeminiGenerateContent, Model: "claude-test"}},
		{"POST", "/v1beta/models/gpt-test:streamGenerateContent?alt=sse", GeminiRequest{Operation: GeminiStreamGenerateContent, Model: "gpt-test"}},
	}
	for _, test := range tests {
		t.Run(test.method+" "+test.target, func(t *testing.T) {
			request := httptest.NewRequest(test.method, test.target, nil)
			got, ok := ParseGeminiRequest(request.Method, request.URL)
			if !ok || got != test.want {
				t.Fatalf("got %#v (%v), want %#v", got, ok, test.want)
			}
		})
	}
}

func TestGeminiV1BetaRejectsAmbiguousTargets(t *testing.T) {
	for _, target := range []string{
		"/v1beta/models?",
		"/v1beta/models?key=secret",
		"/v1beta/models?pageSize=0",
		"/v1beta/models?pageSize=1001",
		"/v1beta/models?pageSize=2&pageSize=1",
		"/v1beta/models?pageToken=a%2Fb",
		"/v1beta/models/%2e%2e",
		"/v1beta/models/vendor%2fmodel",
		"/v1beta/models/../other",
		"/v1beta/models/gpt-test?fields=name",
		"/v1beta/models/gpt-test:generateContent",
		"/v1beta/models/gpt-test:countTokens",
	} {
		request := httptest.NewRequest(http.MethodGet, target, nil)
		if _, ok := ParseGeminiRequest(request.Method, request.URL); ok {
			t.Errorf("accepted GET %s", target)
		}
	}
	for _, target := range []string{
		"/v1beta/models/gpt-test:generateContent?alt=sse",
		"/v1beta/models/gpt-test:streamGenerateContent",
		"/v1beta/models/gpt-test:streamGenerateContent?alt=sse&alt=sse",
		"/v1beta/models/gpt-test:streamGenerateContent?alt=sse&key=secret",
		"/v1beta/models/gpt-test:generateContent:streamGenerateContent?alt=sse",
		"/v1beta/models/gpt-test%3AgenerateContent",
	} {
		request := httptest.NewRequest(http.MethodPost, target, nil)
		if _, ok := ParseGeminiRequest(request.Method, request.URL); ok {
			t.Errorf("accepted POST %s", target)
		}
	}
}

func TestGeminiPublicCallerProofBindsModelAndStreamMode(t *testing.T) {
	const sharedSecret = "fixture-internal-service-token-with-32-characters"
	const source = "203.0.113.9"
	now := time.Unix(2000000000, 0)
	request := httptest.NewRequest(http.MethodPost, "/v1beta/models/gpt-test:streamGenerateContent?alt=sse", nil)
	request.Header.Set("Authorization", "Bearer nn_consumer_123456")
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Idempotency-Key", "unique-call")
	digest := strings.Repeat("a", 64)
	proof, err := SignPublicCaller(sharedSecret, "node-a", request, digest, source, now)
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set(PublicCallerProofHeader, proof)
	request.Header.Set(PublicCallerIPHeader, source)
	if got, _, err := VerifyPublicCaller(sharedSecret, "node-a", request, now); err != nil || got != digest {
		t.Fatalf("valid Gemini request rejected: %v", err)
	}
	for _, target := range []string{
		"/v1beta/models/other-model:streamGenerateContent?alt=sse",
		"/v1beta/models/gpt-test:generateContent",
		"/v1beta/models/gpt-test:streamGenerateContent?alt=sse&extra=true",
	} {
		altered := request.Clone(request.Context())
		altered.URL = httptest.NewRequest(http.MethodPost, target, nil).URL
		if _, _, err := VerifyPublicCaller(sharedSecret, "node-a", altered, now); err == nil {
			t.Errorf("proof also accepted for %s", target)
		}
	}
}
