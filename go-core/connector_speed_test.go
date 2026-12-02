package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestLocalSpeedUsesExactColdPromptAndNativePrefill(t *testing.T) {
	calls := 0
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		if r.Header.Get("Authorization") != "Bearer fixture" {
			t.Error("missing backend authorization")
		}
		var body map[string]json.RawMessage
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Error(err)
		}
		switch r.URL.Path {
		case "/tokenize":
			tokens := make([]int, 4096)
			for i := range tokens {
				tokens[i] = 99
			}
			json.NewEncoder(w).Encode(map[string][]int{"tokens": tokens})
		case "/completion":
			var prompt []int
			json.Unmarshal(body["prompt"], &prompt)
			if len(prompt) != 4064 || string(body["cache_prompt"]) != "false" || string(body["n_predict"]) != "32" || string(body["ignore_eos"]) != "true" {
				t.Errorf("invalid completion: prompt length %d", len(prompt))
			}
			w.Write([]byte(`{"truncated":false,"timings":{"prompt_n":4064,"cache_n":0,"prompt_per_second":125,"predicted_n":32,"predicted_per_second":24}}`))
		default:
			t.Errorf("unexpected path %s", r.URL.Path)
			w.WriteHeader(404)
		}
	}))
	defer backend.Close()
	endpoint, _ := url.Parse(backend.URL + "/v1")
	result, err := measureLocalSpeed(context.Background(), backend.Client(), endpoint, "fixture-model", "fixture", 4096)
	if err != nil || calls != 2 || result.InputTokens != 4064 || result.OutputTokens != 32 || result.DecodeTokensPerSecond != 24 || result.PrefillTokensPerSecond != 125 {
		t.Fatalf("measurement=%+v requests=%d error=%v", result, calls, err)
	}
}

func TestLocalSpeedNativeRuntime(t *testing.T) {
	raw := os.Getenv("NEWNOA_SPEED_TEST_LOCAL_ENDPOINT")
	if raw == "" {
		t.Skip("native local runtime not configured")
	}
	endpoint, err := url.Parse(raw)
	if err != nil || endpoint.Hostname() != "127.0.0.1" {
		t.Fatal("test requires an isolated loopback model")
	}
	model := os.Getenv("NEWNOA_SPEED_TEST_LOCAL_MODEL")
	if model == "" {
		model = "newnoa-speed-fixture"
	}
	key := os.Getenv("NEWNOA_SPEED_TEST_LOCAL_KEY")
	for _, stage := range []int{4096, 8192} {
		ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
		result, measurementErr := measureLocalSpeed(ctx, http.DefaultClient, endpoint, model, key, stage)
		cancel()
		if measurementErr != nil {
			t.Fatalf("%d: %v", stage, measurementErr)
		}
		t.Logf("%d context, %d prompt, Decode %.1f tok/s, Prefill %.1f tok/s", stage, result.InputTokens, result.DecodeTokensPerSecond, result.PrefillTokensPerSecond)
	}
}

func TestLocalSpeedRetriesTokenizationBeforeMeasuringOnce(t *testing.T) {
	var tokenizations, completions atomic.Int32
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/tokenize":
			var sample struct {
				Content string
			}
			if err := json.NewDecoder(r.Body).Decode(&sample); err != nil {
				t.Error(err)
			}
			attempt := tokenizations.Add(1)
			switch attempt {
			case 1:
				if len(sample.Content) != 5*4064 {
					t.Error("unexpected initial sample size")
				}
				_ = json.NewEncoder(w).Encode(map[string][]int{"tokens": make([]int, 3000)})
			case 2:
				if len(sample.Content) != 5*8128 {
					t.Error("short tokenization did not double sample size")
				}
				_ = json.NewEncoder(w).Encode(map[string][]int{"tokens": make([]int, 4500)})
			default:
				t.Error("continued tokenizing after obtaining enough tokens")
				w.WriteHeader(http.StatusInternalServerError)
			}
		case "/completion":
			completions.Add(1)
			var completion struct {
				Prompt []int
			}
			if err := json.NewDecoder(r.Body).Decode(&completion); err != nil || len(completion.Prompt) != 4064 {
				t.Errorf("completion prompt length %d: %v", len(completion.Prompt), err)
			}
			_, _ = io.WriteString(w, `{"timings":{"prompt_n":4064,"cache_n":0,"predicted_n":32,"prompt_per_second":125,"predicted_per_second":24}}`)
		default:
			t.Errorf("unexpected path %q", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer backend.Close()
	endpoint, err := url.Parse(backend.URL + "/v1")
	if err != nil {
		t.Fatal(err)
	}
	got, err := measureLocalSpeed(context.Background(), backend.Client(), endpoint, "fixture", "", 4096)
	if err != nil || got.InputTokens != 4064 || tokenizations.Load() != 2 || completions.Load() != 1 {
		t.Fatalf("measurement %+v after %d tokenization and %d completion calls: %v", got, tokenizations.Load(), completions.Load(), err)
	}
}

func TestLocalSpeedRejectsIncompleteRuntimeEvidence(t *testing.T) {
	const shortest = 4096
	cases := []struct {
		name       string
		window     int
		tokenReply string
		completion func() io.Reader
		status     int
		canceled   bool
		wantCalls  int
		wantError  string
	}{
		{name: "invalid window", window: shortest - 1, wantError: "invalid context stage"},
		{name: "runtime rejects tokenization", window: shortest, status: http.StatusServiceUnavailable, wantCalls: 1, wantError: "tokenization unavailable"},
		{name: "request canceled", window: shortest, canceled: true, wantCalls: 1, wantError: "tokenization unavailable"},
		{name: "insufficient tokens", window: shortest, tokenReply: `{"tokens":[1]}`, wantCalls: 3, wantError: "did not return enough tokens"},
		{name: "malformed completion", window: shortest, completion: func() io.Reader { return strings.NewReader(`{`) }, wantCalls: 2, wantError: "completion unavailable"},
		{name: "oversized completion", window: shortest, completion: func() io.Reader {
			return strings.NewReader(strings.Repeat(" ", (1<<20)+1))
		}, wantCalls: 2, wantError: "completion unavailable"},
	}
	tokens, err := json.Marshal(map[string][]int{"tokens": make([]int, 4064)})
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			if tc.canceled {
				cancel()
			}
			calls := 0
			client := &http.Client{Transport: connectorFlushTransport(func(req *http.Request) (*http.Response, error) {
				calls++
				defer req.Body.Close()
				if err := req.Context().Err(); err != nil {
					return nil, err
				}
				status, payload := http.StatusOK, io.Reader(nil)
				if req.URL.Path == "/tokenize" {
					switch {
					case tc.status != 0:
						status, payload = tc.status, strings.NewReader("")
					case tc.tokenReply != "":
						payload = strings.NewReader(tc.tokenReply)
					default:
						payload = bytes.NewReader(tokens)
					}
				} else if req.URL.Path == "/completion" && tc.completion != nil {
					payload = tc.completion()
				} else {
					t.Fatalf("unexpected runtime request: %s", req.URL.Path)
				}
				return &http.Response{StatusCode: status, Body: io.NopCloser(payload)}, nil
			})}
			endpoint := &url.URL{Scheme: "http", Host: "127.0.0.1:12345", Path: "/v1"}
			got, err := measureLocalSpeed(ctx, client, endpoint, "fixture", "", tc.window)
			if err == nil || !strings.Contains(err.Error(), tc.wantError) || calls != tc.wantCalls || got != (localSpeedMeasurement{}) {
				t.Fatalf("measurement %+v, calls %d, error %v", got, calls, err)
			}
		})
	}
}
