package main

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	peernet "github.com/newnoa/newnoa-maas/go-server/network"
)

func TestModelFailoverClassifiesExplicitAdmissionDenials(t *testing.T) {
	for _, row := range []struct {
		err    error
		reason string
	}{
		{&controlError{status: 429}, "concurrency"},
		{&controlError{status: 408}, "concurrency"},
		{&controlError{status: 402, diagnosticID: "7fbae480-158c-40d6-8fdd-8d31fe144e52"}, "points"},
		{&controlError{status: 402}, ""},
		{&controlError{status: 503}, ""},
		{&controlError{status: 503, body: []byte(`{"error":{"code":"model_node_unavailable"}}`)}, "unavailable"},
		{&controlError{status: 401}, ""},
		{errors.New("missing response"), ""},
	} {
		if got := modelFailoverAdmission(row.err); got != row.reason {
			t.Fatalf("classifying %v: got %q, want %q", row.err, got, row.reason)
		}
	}
}

func TestModelFailoverClassifiesStructuredSupplierRefusals(t *testing.T) {
	headers := http.Header{"Content-Type": []string{"application/json"}}
	for _, row := range []struct {
		status int
		body   string
		reason string
	}{
		{402, `{"error":{"code":"insufficient_balance","message":"Top up"}}`, "upstream-balance"},
		{429, `{"error":{"code":"insufficient_quota"}}`, "upstream-balance"},
		{429, `{"error":{"type":"rate_limit_error"}}`, "concurrency"},
		{429, `{"error":{"code":429,"status":"RESOURCE_EXHAUSTED"}}`, "concurrency"},
		{503, `{"error":{"type":"overloaded_error"}}`, "unavailable"},
		{500, `{"error":{"type":"server_error"}}`, ""},
		{429, `{"error":{"type":"rate_limit_error"},"usage":{"output_tokens":1}}`, ""},
		{429, `proxy error`, ""},
	} {
		if got := peernet.ModelFailoverUpstream(row.status, headers, []byte(row.body)); got != row.reason {
			t.Fatalf("classifying %d %s: got %q, want %q", row.status, row.body, got, row.reason)
		}
	}
}

func TestModelFailoverPayloadBindsProtocolAndRequest(t *testing.T) {
	const responses = "/v1/responses"
	body := []byte(`{"input":"same","model":"first"}`)
	base := peernet.ModelFailoverPayloadHash(responses, "", body)
	if len(base) != 64 || base != peernet.ModelFailoverPayloadHash(responses, "", []byte(`{"model":"second","input":"same"}`)) {
		t.Fatal("model substitution changed failover payload identity")
	}
	for _, other := range []string{
		peernet.ModelFailoverPayloadHash(responses, "", []byte(`{"input":"changed"}`)),
		peernet.ModelFailoverPayloadHash(responses, "other-beta", body),
		peernet.ModelFailoverPayloadHash("/v1/messages", "", body),
		peernet.ModelFailoverPayloadHash(peernet.GeminiModelsPath, "generate", body),
	} {
		if len(other) != 64 || base == other {
			t.Fatal("different request reused failover payload identity")
		}
	}
	if peernet.ModelFailoverPayloadHash(responses, "", []byte(`null`)) != "" {
		t.Fatal("non-object request received a failover identity")
	}
	if peernet.ModelFailoverPayloadHash(peernet.GeminiModelsPath, "generate", body) == peernet.ModelFailoverPayloadHash(peernet.GeminiModelsPath, "generate", []byte(`{"input":"same","model":"second"}`)) {
		t.Fatal("Gemini body field was omitted from binding")
	}
}

func TestModelFailoverStructuredSupplierRefusalExcludesAmbiguousResponses(t *testing.T) {
	for _, row := range []struct{ name, contentType, outcome, body string }{
		{"non JSON", "text/plain", "", `{"error":{"code":"rate_limit_error"}}`},
		{"unknown outcome", "application/json", "unknown", `{"error":{"code":"rate_limit_error"}}`},
		{"oversized", "application/json", "", `{"error":{"code":"rate_limit_error"}}` + strings.Repeat(" ", peernet.ModelFailoverErrorLimit)},
		{"no error object", "application/json", "", `{"message":"retry"}`},
		{"mismatched status", "application/json", "", `{"error":{"code":"overloaded_error"}}`},
		{"empty classification", "application/json", "", `{"error":{"message":"retry"}}`},
	} {
		t.Run(row.name, func(t *testing.T) {
			header := http.Header{"Content-Type": {row.contentType}}
			header.Set("X-Newnoa-Outcome", row.outcome)
			if reason := peernet.ModelFailoverUpstream(429, header, []byte(row.body)); reason != "" {
				t.Fatalf("ambiguous result allowed fallback: %q", reason)
			}
		})
	}
}

func TestGatewayModelFailoverRequiresConfirmedSettlementForIdempotentAttempt(t *testing.T) {
	const nonce = "a17e0f30-72c3-4910-845b-c84e34710bd7"
	const raw = `{"model":"fixture","input":"test"}`
	for _, tc := range []struct {
		name, stage, nonce, finish, reason string
		status, executions, records        int
		idem                               bool
	}{
		{"authorize rejects", "authorize", "", "", "unavailable", 503, 0, 0, false},
		{"pre-dispatch peer offline", "peer", "", "", "unavailable", 503, 0, 0, false},
		{"dispatch denies concurrency", "dispatch", nonce, "", "concurrency", 429, 0, 0, true},
		{"queue expires", "queue", nonce, "recorded", "concurrency", 408, 0, 1, true},
		{"permit refused", "consume", nonce, "recorded", "concurrency", 429, 0, 1, true},
		{"pre-request dial refused", "dial", nonce, "recorded", "unavailable", 502, 0, 1, true},
		{"confirmed rate limit", "supplier", nonce, "recorded", "concurrency", 429, 1, 1, true},
		{"confirmed balance refusal", "balance", nonce, "recorded", "upstream-balance", 502, 1, 1, true},
		{"finalization failed", "supplier", nonce, "finalize-failed", "", 429, 1, 0, true},
		{"refusal not acknowledged", "supplier", nonce, "recording-failed", "", 429, 1, 1, true},
		{"refusal unmatched", "supplier", nonce, "not-recorded", "", 429, 1, 1, true},
		{"malformed nonce", "supplier", "broken", "", "", 429, 1, 0, true},
		{"safe refusal without idempotency", "supplier", "", "", "concurrency", 429, 1, 0, false},
		{"unknown upstream execution", "unknown", nonce, "", "", 502, 1, 0, true},
		{"standby rejection", "standby", nonce, "recorded", "concurrency", 429, 1, 1, true},
		{"standby rejection without binding", "standby", "", "recorded", "", 429, 1, 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var executions, records, dispatches atomic.Int32
			var finalized atomic.Bool
			upstream := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				executions.Add(1)
				w.Header().Set("Content-Type", "application/json")
				switch tc.stage {
				case "balance", "standby":
					w.WriteHeader(http.StatusPaymentRequired)
					io.WriteString(w, `{"error":{"code":"insufficient_balance"}}`)
				case "unknown":
					w.Header().Set("X-Newnoa-Outcome", "unknown")
					fallthrough
				default:
					w.Header().Set("Retry-After", "1")
					w.WriteHeader(http.StatusTooManyRequests)
					io.WriteString(w, `{"error":{"type":"rate_limit_error"}}`)
				}
			}))
			defer upstream.Close()
			api := meterFixtureServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch tail := strings.TrimPrefix(r.URL.Path, "/api/v1/internal"); tail {
				case "/authorize":
					switch tc.stage {
					case "authorize":
						w.WriteHeader(503)
						io.WriteString(w, `{"error":{"code":"model_node_unavailable"}}`)
					case "peer":
						io.WriteString(w, `{"model":"fixture","modelType":"llm","peer":{"private":true}}`)
					default:
						io.WriteString(w, `{"model":"fixture","modelType":"llm"}`)
					}
				case "/dispatches":
					attempt := dispatches.Add(1)
					var body map[string]any
					if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
						t.Error(err)
					}
					if tc.nonce == nonce {
						if body["idempotencyKey"] != "test-idempotency" || body["failoverNonce"] != nonce || body["failoverPayloadHash"] != peernet.ModelFailoverPayloadHash("/v1/responses", "", []byte(raw)) {
							t.Errorf("missing dispatch payload binding: %v", body)
						}
					} else if body["failoverNonce"] != nil || body["failoverPayloadHash"] != nil {
						t.Error("added invalid continuation binding")
					}
					if tc.stage == "dispatch" || (tc.stage == "standby" && attempt == 2) {
						w.WriteHeader(http.StatusTooManyRequests)
						return
					}
					endpoint := upstream.URL
					if tc.stage == "dial" {
						endpoint = "https://127.0.0.1:1"
					}
					data := map[string]any{"requestId": "request-test", "permit": "permit-test", "endpoint": endpoint, "modelType": "llm", "pooledCredential": tc.stage == "standby"}
					if tc.stage == "queue" {
						data["admissionStatus"], data["retryAfterMillis"], data["queueDeadlineAt"] = "queued", 1, time.Now().Add(time.Minute)
					}
					json.NewEncoder(w).Encode(data)
				case "/dispatches/request-test/poll":
					w.WriteHeader(http.StatusRequestTimeout)
				case "/dispatches/request-test/consume":
					if tc.stage == "consume" {
						w.WriteHeader(http.StatusTooManyRequests)
						return
					}
					io.WriteString(w, `{}`)
				case "/requests/request-test/finalize":
					if tc.finish == "finalize-failed" {
						w.WriteHeader(503)
						return
					}
					if finalized.Swap(true) {
						t.Error("attempt finalized more than once")
					}
					io.WriteString(w, `{}`)
				case "/requests/request-test/model-failover-refusal":
					records.Add(1)
					var data map[string]any
					if err := json.NewDecoder(r.Body).Decode(&data); err != nil || !finalized.Load() || data["gatewayId"] != "fixture" || data["permit"] != "permit-test" {
						t.Errorf("invalid refusal evidence: %v", data)
					}
					if tc.reason != "" && data["reason"] != tc.reason {
						t.Errorf("recorded wrong refusal: %v", data)
					}
					switch tc.finish {
					case "recording-failed":
						w.WriteHeader(http.StatusConflict)
					case "not-recorded":
						io.WriteString(w, `{"recorded":false}`)
					default:
						io.WriteString(w, `{"recorded":true}`)
					}
				case "/requests/request-test/balance-rejection":
					io.WriteString(w, `{"recorded":true}`)
				default:
					io.WriteString(w, `{}`)
				}
			}))
			defer api.Close()
			g := newGateway(api.URL, "internal", "fixture", []string{"127.0.0.1"})
			g.egress = upstream.Client()
			if tc.stage == "standby" {
				g.balanceRules = balanceRules{{Origin: upstream.URL, Status: 402, Code: "insufficient_balance"}}
			}
			req := httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(raw))
			req.Header.Set("Authorization", "Bearer ses_fixture")
			req.Header.Set("X-Api-Key", "nn_fixture")
			if tc.idem {
				req.Header.Set("Idempotency-Key", "test-idempotency")
			}
			if tc.nonce != "" {
				req.Header.Set(peernet.ModelFailoverNonceHeader, tc.nonce)
			}
			w := httptest.NewRecorder()
			g.ServeHTTP(w, req)
			if w.Code != tc.status || w.Header().Get(modelFailoverHeader) != tc.reason || int(executions.Load()) != tc.executions || int(records.Load()) != tc.records {
				t.Fatalf("status=%d reason=%q executions=%d records=%d body=%s", w.Code, w.Header().Get(modelFailoverHeader), executions.Load(), records.Load(), w.Body)
			}
		})
	}
}
