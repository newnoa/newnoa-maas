package main

import (
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	peernet "github.com/newnoa/newnoa-maas/go-server/network"
)

func TestHostedFailoverSignalsOnlyConfirmedSafeRefusals(t *testing.T) {
	const requestBody = `{"model":"` + hostedFixtureID + `","messages":[{"role":"user","content":"fixture"}]}`
	const nonce = "f667b4cc-44c0-4428-9021-be5fc597faf6"
	for _, tc := range []struct {
		name, stage, nonce, acknowledgement, wantReason, wantReported string
		status, wantStatus, executions, finishes                      int
	}{
		{"authenticated catalog rejects revoked session", "catalog", "", "", "", "", 401, 401, 0, 0},
		{"catalog service unavailable", "catalog", "", "", "", "", 503, 502, 0, 0},
		{"duplicate remains terminal", "admission", nonce, "", "", "", 409, 409, 0, 0},
		{"points admission remains retryable", "admission", nonce, "", "points", "", 402, 402, 0, 0},
		{"concurrency admission remains retryable", "admission", nonce, "", "concurrency", "", 429, 429, 0, 0},
		{"balance confirmed once", "supplier", nonce, "recorded", "upstream-balance", "upstream-balance", 402, 502, 1, 1},
		{"balance without deduplication", "supplier", "", "recorded", "upstream-balance", "", 402, 502, 1, 1},
		{"closure lacks refusal evidence", "supplier", nonce, "not-recorded", "", "upstream-balance", 402, 502, 1, 1},
		{"closure unavailable keeps refusal pending", "supplier", nonce, "unavailable", "", "upstream-balance", 402, 502, 1, 2},
		{"unknown model result never retries", "supplier", nonce, "unknown", "", "", 429, 429, 1, 1},
		{"confirmed dial refusal", "dial", nonce, "recorded", "unavailable", "unavailable", 0, 502, 0, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var executions, finishes atomic.Int32
			supplier := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				executions.Add(1)
				w.Header().Set("Content-Type", "application/json")
				if tc.acknowledgement == "unknown" {
					w.Header().Set("X-Newnoa-Outcome", "unknown")
				}
				w.WriteHeader(tc.status)
				io.WriteString(w, `{"error":{"type":"insufficient_balance"}}`)
			}))
			defer supplier.Close()
			api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if hostedMeterFixtureAck(t, w, r) {
					return
				}
				switch {
				case r.URL.Path == "/api/v1/me":
					io.WriteString(w, `{"id":"`+hostedFixtureID+`"}`)
				case r.URL.Path == "/api/v1/client/hosted/models":
					if tc.stage == "catalog" {
						w.WriteHeader(tc.status)
						return
					}
					io.WriteString(w, `[{"id":"`+hostedFixtureID+`","name":"fixture","model":"fixture","modelType":"llm"}]`)
				case r.URL.Path == "/api/v1/client/hosted/dispatches":
					var params map[string]any
					if err := json.NewDecoder(r.Body).Decode(&params); err != nil {
						t.Error(err)
					}
					if tc.nonce == "" {
						if params["failoverNonce"] != nil || params["failoverPayloadHash"] != nil {
							t.Error("unexpected failover binding")
						}
					} else if params["failoverNonce"] != nonce || params["idempotencyKey"] != "hosted-fixture-idem" || params["failoverPayloadHash"] != peernet.ModelFailoverPayloadHash("/v1/chat/completions", "", []byte(requestBody)) {
						t.Errorf("hosted dispatch lost continuation binding: %v", params)
					}
					if tc.stage == "admission" {
						if tc.status == 402 {
							w.Header().Set("X-Newnoa-Diagnostic-Id", hostedFixtureID)
						}
						w.WriteHeader(tc.status)
						return
					}
					_ = json.NewEncoder(w).Encode(map[string]any{"accountId": hostedFixtureID, "keyId": hostedFixtureID, "requestId": hostedFixtureID, "reportToken": hostedFixtureReportToken, "model": "fixture", "modelType": "llm", "endpoint": "http://upstream.test", "revision": 1})
				case strings.HasSuffix(r.URL.Path, "/finish"):
					finishes.Add(1)
					if r.Header.Get("Authorization") != "Bearer "+hostedFixtureReportToken {
						t.Error("missing report identity")
					}
					var report map[string]any
					decodeHostedFixtureClosure(t, r, &report)
					if report["status"] != "failed" || (tc.wantReported == "" && report["failoverRefusal"] != nil) || (tc.wantReported != "" && report["failoverRefusal"] != tc.wantReported) {
						t.Errorf("unexpected refusal report: %v", report)
					}
					if tc.acknowledgement == "unavailable" {
						w.WriteHeader(503)
						return
					}
					_ = json.NewEncoder(w).Encode(map[string]any{"finalized": true, "failoverRecorded": tc.acknowledgement == "recorded"})
				default:
					io.WriteString(w, `{}`)
				}
			}))
			defer api.Close()
			c := newCore(t.TempDir(), "http://127.0.0.1:1")
			c.control = api.URL
			c.onlineSupply = fixturePublicPolicy(supplier)
			if tc.stage == "dial" {
				c.onlineSupply.connect = func(_ context.Context, network, _ string) (net.Conn, error) {
					return nil, &net.OpError{Op: "dial", Net: network, Err: net.ErrClosed}
				}
			}
			defer c.shutdown()
			method, path := http.MethodPost, "/v1/chat/completions"
			if tc.stage == "catalog" {
				method, path = http.MethodGet, "/v1/models"
			}
			r := httptest.NewRequest(method, path, strings.NewReader(requestBody))
			r.Header.Set("Authorization", "Bearer ses_fixture")
			r.Header.Set("Content-Type", "application/json")
			r.Header.Set("X-Api-Key", "nn_fixture")
			if tc.nonce != "" {
				r.Header.Set("Idempotency-Key", "hosted-fixture-idem")
			}
			r = r.WithContext(context.WithValue(r.Context(), failoverAttemptContext{}, tc.nonce))
			w := httptest.NewRecorder()
			capture := newFailoverCapture(w)
			c.hostedInference(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				t.Error("hosted call fell through to gateway")
				w.WriteHeader(500)
			})).ServeHTTP(capture, r)
			if capture.reason != tc.wantReason || capture.status != tc.wantStatus || int(executions.Load()) != tc.executions || int(finishes.Load()) != tc.finishes {
				t.Fatalf("status=%d reason=%q executions=%d finishes=%d", capture.status, capture.reason, executions.Load(), finishes.Load())
			}
		})
	}
}
