package main

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
)

func TestFailoverProxyUsesOrderedModelMappingsAndNewConversationUsesPrimary(t *testing.T) {
	const (
		session     = "Bearer ses_model_failover_fixture"
		mainKey     = "main-key-failover-fixture"
		firstKey    = "first-backup-failover-fixture"
		secondKey   = "second-backup-failover-fixture"
		source      = "4b04c6c8-360d-4183-900b-8eb153c08d6d"
		firstModel  = "cbde9c41-999c-45ed-9d0b-0712b190352e"
		secondModel = "da800027-b070-4ac7-b20d-b1fb3b99f92e"
		firstID     = "027cea09-2248-4272-8cfd-1d9102193ea6"
		secondID    = "4b7e263a-9e02-45fb-a508-40777ca3a093"
		protocol    = "/v1/responses"
		idempotency = "failover-test-idempotency"
	)
	for _, scenario := range []struct {
		name            string
		negative        bool
		firstRefusal    int
		firstSignal     string
		primaryFailures int
		want            []string
		wantStatus      int
	}{
		{"primary succeeds", false, 200, "", 0, []string{mainKey}, 200},
		{"concurrency recovers on second attempt", false, 429, "concurrency", 1, []string{mainKey, mainKey}, 200},
		{"connection recovers on third attempt", false, 503, "unavailable", 2, []string{mainKey, mainKey, mainKey}, 200},
		{"concurrency exhausts primary then uses backups", false, 429, "concurrency", 3, []string{mainKey, mainKey, mainKey, firstKey, secondKey}, 200},
		{"points immediately uses backups", false, 402, "points", 3, []string{mainKey, firstKey, secondKey}, 200},
		{"upstream balance immediately uses backups even with status 429", false, 429, "upstream-balance", 3, []string{mainKey, firstKey, secondKey}, 200},
		{"verified negative balance skips primary", true, 200, "", 0, []string{firstKey, secondKey}, 200},
		{"ambiguous server failure remains terminal", false, 502, "", 1, []string{mainKey}, 502},
		{"authorization refusal remains terminal", false, 403, "unavailable", 1, []string{mainKey}, 403},
		{"streaming commits before any fallback", false, 200, "unavailable", 1, []string{mainKey}, 200},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			routeByKey := map[string]string{mainKey: source, firstKey: firstModel, secondKey: secondModel}
			control := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Header.Get("Authorization") != session {
					t.Error("missing paired session")
					w.WriteHeader(401)
					return
				}
				w.Header().Set("Content-Type", "application/json")
				switch r.URL.Path {
				case "/api/v1/client/model-failover/plan":
					if r.Header.Get("X-Api-Key") != mainKey {
						t.Error("routing plan used a non-primary credential")
					}
					_ = json.NewEncoder(w).Encode(failoverPlan{
						Enabled: true, SkipPrimary: scenario.negative, SourceID: source,
						Candidates: []failoverCandidate{
							{KeyID: firstID, Model: hostedModel{ID: firstModel, InferencePath: protocol}},
							{KeyID: secondID, Model: hostedModel{ID: secondModel, InferencePath: protocol}},
						},
					})
				case "/api/v1/me/api-keys/" + firstID + "/copy-secret":
					_ = json.NewEncoder(w).Encode(map[string]string{"secret": firstKey})
				case "/api/v1/me/api-keys/" + secondID + "/copy-secret":
					_ = json.NewEncoder(w).Encode(map[string]string{"secret": secondKey})
				default:
					t.Errorf("unexpected control path %s", r.URL.Path)
					w.WriteHeader(404)
				}
			}))
			defer control.Close()
			type attempt struct{ key, nonce string }
			attempts := make(chan attempt, 15)
			primaryAttempts := make(map[string]int)
			gateway := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				key := r.Header.Get("X-Api-Key")
				var request struct {
					Model string `json:"model"`
					Input string `json:"input"`
				}
				if json.NewDecoder(r.Body).Decode(&request) != nil ||
					request.Model != routeByKey[key] || request.Input != "same compressed input" ||
					r.Header.Get("Authorization") != session || r.Header.Get("Idempotency-Key") != idempotency {
					t.Error("attempt lost its configured model, compressed input, or paired identity")
				}
				nonce := r.Header.Get("X-Newnoa-Failover-Nonce")
				attempts <- attempt{key, nonce}
				switch key {
				case mainKey:
					primaryAttempts[nonce]++
					if primaryAttempts[nonce] <= scenario.primaryFailures {
						if scenario.firstSignal != "" {
							w.Header().Set(failoverSignalHeader, scenario.firstSignal)
						}
						w.WriteHeader(scenario.firstRefusal)
					}
					w.Header().Set("Content-Type", "text/event-stream")
					w.(http.Flusher).Flush()
					_, _ = io.WriteString(w, "data: primary\n\n")
				case firstKey:
					w.Header().Set(failoverSignalHeader, "upstream-balance")
					http.Error(w, "upstream quota", 429)
				case secondKey:
					_, _ = io.WriteString(w, "backup success")
				}
			}))
			defer gateway.Close()
			inference, err := inferenceWithSelector(gateway.URL, nil)
			if err != nil {
				t.Fatal(err)
			}
			c := &core{control: control.URL}
			handler := c.withModelFailover(inference)
			invoke := func(conversation string, status int, want []string) {
				t.Helper()
				request := httptest.NewRequest(http.MethodPost, protocol, strings.NewReader(`{"model":"`+source+`","input":"same compressed input"}`))
				request.Header.Set("Authorization", session)
				request.Header.Set("X-Api-Key", mainKey)
				request.Header.Set("X-Newnoa-Conversation-Id", conversation)
				request.Header.Set("Idempotency-Key", idempotency)
				output := httptest.NewRecorder()
				handler.ServeHTTP(output, request)
				var got []string
				var nonce string
				for len(attempts) != 0 {
					row := <-attempts
					if row.nonce == "" || nonce != "" && nonce != row.nonce {
						t.Fatal("attempts did not share the original failover nonce")
					}
					nonce = row.nonce
					got = append(got, row.key)
				}
				if !reflect.DeepEqual(got, want) || output.Code != status || output.Header().Get(failoverSignalHeader) != "" {
					t.Fatalf("attempts %v, status %d, headers %v; want %v and %d", got, output.Code, output.Header(), want, status)
				}
			}
			invoke("first", scenario.wantStatus, scenario.want)
			if !scenario.negative && scenario.want[len(scenario.want)-1] == secondKey {
				invoke("first", 200, []string{secondKey})
				invoke("new", scenario.wantStatus, scenario.want)
			}
		})
	}
}

func TestFailoverCaptureHoldsOnlyExplicitRejections(t *testing.T) {
	for _, test := range []struct {
		name   string
		status int
		signal string
		hold   bool
	}{
		{"authorized limit", 429, "concurrency", true},
		{"points", 402, "points", true},
		{"upstream balance", 402, "upstream-balance", true},
		{"safe connection", 503, "unavailable", true},
		{"ambiguous service failure", 503, "", false},
		{"unauthorized", 403, "unavailable", false},
		{"already streaming", 200, "unavailable", false},
	} {
		t.Run(test.name, func(t *testing.T) {
			output := httptest.NewRecorder()
			output.Header().Set("X-Newnoa-Proxy", "existing")
			writer := newFailoverCapture(output)
			writer.Header().Set(failoverSignalHeader, test.signal)
			writer.WriteHeader(test.status)
			_, _ = io.WriteString(writer, "example")
			writer.Flush()
			if (writer.reason != "") != test.hold {
				t.Fatalf("reason %q, expected hold %v", writer.reason, test.hold)
			}
			if test.hold && output.Body.Len() != 0 {
				t.Fatal("refusal was written before choosing a target")
			}
			writer.release()
			if output.Code != test.status || output.Body.String() != "example" ||
				output.Header().Get(failoverSignalHeader) != "" || output.Header().Get("X-Newnoa-Proxy") != "existing" {
				t.Fatalf("unexpected final response: %d %v %q", output.Code, output.Header(), output.Body.String())
			}
		})
	}
}

func TestFailoverStopsWhenRequestIsCanceledDuringPrimaryRetry(t *testing.T) {
	const key = "primary-key-failover-fixture"
	const model = "4b04c6c8-360d-4183-900b-8eb153c08d6d"
	control := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/client/model-failover/plan" {
			t.Errorf("unexpected request after cancellation: %s", r.URL.Path)
			http.NotFound(w, r)
			return
		}
		_ = json.NewEncoder(w).Encode(failoverPlan{Enabled: true, SourceID: model})
	}))
	defer control.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	r := httptest.NewRequestWithContext(ctx, http.MethodPost, "/v1/responses", strings.NewReader(`{"model":"`+model+`"}`))
	r.Header.Set("Authorization", "Bearer ses_model_failover_fixture")
	r.Header.Set("X-Api-Key", key)
	attempts := 0
	c := &core{control: control.URL}
	c.withModelFailover(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		attempts++
		w.Header().Set(failoverSignalHeader, "concurrency")
		w.Header().Set("Retry-After", "5")
		w.WriteHeader(http.StatusTooManyRequests)
		cancel()
	})).ServeHTTP(httptest.NewRecorder(), r)
	if attempts != 1 {
		t.Fatalf("sent %d attempts after cancellation; want 1", attempts)
	}
}

func TestFailoverRewritePreservesTheCompressedToolResultAndExactNumbers(t *testing.T) {
	body := []byte(`{"model":"primary","input":[{"type":"function_call_output","output":"TOON example"}],"number":900719925474099312345}`)
	req := httptest.NewRequest(http.MethodPost, "/v1/responses", nil)
	setInferenceBody(req, body)
	if got := failoverRequestedModel(req, body); got != "primary" {
		t.Fatalf("got request model %q", got)
	}
	next, ok := failoverModelRequest(req, body, "f667b4cc-44c0-4428-9021-be5fc597faf6")
	if !ok {
		t.Fatal("could not rewrite the authorized model")
	}
	raw, err := io.ReadAll(next.Body)
	if err != nil || string(raw) != strings.Replace(string(body), `"primary"`, `"f667b4cc-44c0-4428-9021-be5fc597faf6"`, 1) {
		t.Fatalf("rewrote more than model: %s (%v)", raw, err)
	}
}
