package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestFailoverPreservesUnsupportedAndStatefulRequests(t *testing.T) {
	for _, tc := range []struct{ name, path, body, header, value string }{
		{"not a conversation", "/v1/embeddings", `{"model":"primary"}`, "", ""},
		{"custom query", "/v1/responses?x=y", `{"model":"primary"}`, "", ""},
		{"unknown JSON", "/v1/responses", `[]`, "", ""},
		{"previous response", "/v1/responses", `{"model":"primary","previous_response_id":"previous-1"}`, "", ""},
		{"conversation reference", "/v1/responses", `{"model":"primary","conversation":{"id":"existing"}}`, "", ""},
		{"signed payload", "/v1/responses", `{"model":"primary"}`, "Content-Digest", "sha-256=:bodydigest:"},
		{"non-JSON payload", "/v1/responses", `{"model":"primary"}`, "Content-Type", "text/plain"},
		{"invalid media type", "/v1/responses", `{"model":"primary"}`, "Content-Type", "none"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			control := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				t.Error("ineligible request queried failover plan")
				http.NotFound(w, r)
			}))
			defer control.Close()
			c := &core{control: control.URL}
			r := httptest.NewRequest(http.MethodPost, tc.path, strings.NewReader(tc.body))
			r.Header.Set("Authorization", "Bearer ses_fixture")
			r.Header.Set("X-Api-Key", "fixture-key")
			if tc.header != "" {
				r.Header.Set(tc.header, tc.value)
			}
			w := httptest.NewRecorder()
			c.withModelFailover(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				body, err := io.ReadAll(r.Body)
				if err != nil || string(body) != tc.body || r.URL.RequestURI() != tc.path || r.Context().Value(failoverAttemptContext{}) != nil {
					t.Errorf("request changed: %s %q %v", r.URL.RequestURI(), body, err)
				}
				w.WriteHeader(http.StatusAccepted)
			})).ServeHTTP(w, r)
			if w.Code != http.StatusAccepted {
				t.Fatalf("unsupported request got %d", w.Code)
			}
		})
	}
	for _, path := range []string{"/v1/responses", "/v1beta/models/primary:generateContent"} {
		r := httptest.NewRequest(http.MethodPost, path, failoverUnreadableBody{})
		r.Header.Set("Authorization", "Bearer ses_fixture")
		r.Header.Set("X-Api-Key", "fixture-key")
		w := httptest.NewRecorder()
		(&core{}).withModelFailover(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
			t.Error("unreadable request was forwarded")
		})).ServeHTTP(w, r)
		if w.Code != http.StatusRequestEntityTooLarge {
			t.Fatalf("unreadable %s request got %d", path, w.Code)
		}
	}
}

type failoverUnreadableBody struct{}

func (failoverUnreadableBody) Read([]byte) (int, error) { return 0, errors.New("fixture read failed") }

func TestFailoverGeminiRewritePreservesBodyAndChecksMedia(t *testing.T) {
	const id = "f667b4cc-44c0-4428-9021-be5fc597faf6"
	r := httptest.NewRequest(http.MethodPost, "/v1beta/models/primary:streamGenerateContent?alt=sse", nil)
	body := []byte(`{"contents":[{"parts":[{"text":"hello"}]}]}`)
	if got := failoverRequestedModel(r, body); got != "primary" {
		t.Fatalf("Gemini source model = %q", got)
	}
	model := hostedModel{ID: id, InferencePath: "/v1/chat/completions"}
	if !failoverCompatible(r, body, model) || failoverCompatible(r, body, hostedModel{InferencePath: "/v1/images/generations"}) {
		t.Fatal("unexpected Gemini protocol compatibility")
	}
	image := []byte(`{"contents":[{"parts":[{"inlineData":{"mimeType":"image/png","data":"AAAA"}}]}]}`)
	if failoverCompatible(r, image, model) {
		t.Fatal("image was eligible on a text-only backup")
	}
	target, ok := failoverModelRequest(r, body, id)
	if !ok || target.URL.Path != "/v1beta/models/"+id+":streamGenerateContent" || target.URL.Query().Get("alt") != "sse" {
		t.Fatalf("wrong Gemini target %v, %v", target, ok)
	}
	got, err := io.ReadAll(target.Body)
	if err != nil || string(got) != string(body) || r.URL.Path != "/v1beta/models/primary:streamGenerateContent" {
		t.Fatalf("Gemini body changed: %q (%v) or original URL was rewritten", got, err)
	}
	plain := httptest.NewRequest(http.MethodPost, "/v1/responses", nil)
	for _, row := range []struct{ target, body string }{
		{"invalid model", `{"model":"primary"}`},
		{id, `[]`},
		{id, `{"input":"missing model"}`},
		{id, `{"model":"primary","model":"different"}`},
	} {
		if result, ok := failoverModelRequest(plain, []byte(row.body), row.target); ok || result != nil {
			t.Fatalf("ambiguous request accepted target=%q body=%q", row.target, row.body)
		}
	}
}

func TestFailoverBackupSelectionSkipsInvalidAndReleasesFinalRefusal(t *testing.T) {
	const id = "f667b4cc-44c0-4428-9021-be5fc597faf6"
	const invalidCredential = "bc1ef4a0-d674-4d48-9015-8c1a98b13689"
	const goodCredential = "80ab3637-95b8-449a-bd73-fef57a93cc10"
	for _, tc := range []struct {
		name, path, wantBody string
		attempted            bool
		wantStatus           int
	}{
		{"last supplier refused", "/v1/responses", "remaining refusal", true, 402},
		{"no Gemini backup", "/v1beta/models/primary:generateContent", "No authorized backup", false, 402},
		{"all candidates unusable", "/v1/messages", "No authorized backup", false, 402},
	} {
		t.Run(tc.name, func(t *testing.T) {
			api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/api/v1/client/model-failover/plan":
					_ = json.NewEncoder(w).Encode(failoverPlan{
						Enabled: true, SkipPrimary: true, SourceID: id,
						Candidates: []failoverCandidate{
							{KeyID: "invalid", Model: hostedModel{ID: id, InferencePath: "/v1/responses"}},
							{KeyID: goodCredential, Model: hostedModel{ID: "invalid model", InferencePath: "/v1/responses"}},
							{KeyID: invalidCredential, Model: hostedModel{ID: id, InferencePath: "/v1/responses"}},
							{KeyID: goodCredential, Model: hostedModel{ID: id, InferencePath: "/v1/responses"}},
						},
					})
				case "/api/v1/me/api-keys/" + invalidCredential + "/copy-secret":
					w.WriteHeader(http.StatusForbidden)
				case "/api/v1/me/api-keys/" + goodCredential + "/copy-secret":
					_ = json.NewEncoder(w).Encode(map[string]string{"secret": "valid-backup-key"})
				default:
					t.Errorf("unexpected API request %s", r.URL.Path)
					http.NotFound(w, r)
				}
			}))
			defer api.Close()
			c := &core{control: api.URL}
			// The Gemini request carries image input, which the text-only backup cannot accept.
			body := `{"model":"primary","contents":[{"parts":[{"inlineData":{"mimeType":"image/png","data":"AAAA"}}]}]}`
			r := httptest.NewRequest(http.MethodPost, tc.path, strings.NewReader(body))
			r.Header.Set("Authorization", "Bearer ses_fixture")
			r.Header.Set("X-Api-Key", "primary-key")
			w := httptest.NewRecorder()
			attempts := 0
			c.withModelFailover(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				attempts++
				if r.Header.Get("X-Api-Key") != "valid-backup-key" {
					t.Error("wrong backup credential")
				}
				w.Header().Set(failoverSignalHeader, "upstream-balance")
				http.Error(w, "remaining refusal", 402)
			})).ServeHTTP(w, r)
			if (attempts == 1) != tc.attempted || w.Code != tc.wantStatus || !strings.Contains(w.Body.String(), tc.wantBody) || w.Header().Get(failoverSignalHeader) != "" {
				t.Fatalf("attempts=%d status=%d body=%q", attempts, w.Code, w.Body.String())
			}
		})
	}
}

func TestFailoverConversationPinsExpireAndRespectCapacity(t *testing.T) {
	const key = "key"
	candidate := failoverCandidate{KeyID: key}
	pins := failoverConversations{pins: make(map[string]failoverPin)}
	pins.set("", candidate)
	if pins.get("") != (failoverCandidate{}) || len(pins.pins) != 0 {
		t.Fatal("an absent conversation gained a pin")
	}
	pins.set(key, candidate)
	pins.set(key, failoverCandidate{})
	if pins.get(key) != (failoverCandidate{}) {
		t.Fatal("cleared conversation retained its pin")
	}
	for i := range 2048 {
		pins.set(strconv.Itoa(i), candidate)
	}
	pins.set(key, candidate)
	if pins.get(key) != (failoverCandidate{}) || len(pins.pins) != 2048 {
		t.Fatal("live pins exceeded the capacity or were evicted")
	}
	pins.pins["0"] = failoverPin{candidate, time.Now().Add(-time.Second)}
	pins.set(key, candidate)
	if pins.get(key) != candidate || pins.get("0") != (failoverCandidate{}) || len(pins.pins) != 2048 {
		t.Fatal("expired conversation did not release capacity")
	}
	r := httptest.NewRequest(http.MethodPost, "/v1/responses", nil)
	r.Header.Set("X-Newnoa-Conversation-Id", "generated-id")
	r = r.WithContext(context.WithValue(r.Context(), generatedHistoryConversation{}, true))
	if got := failoverConversation(r, []byte(`{}`), key); got != "" {
		t.Fatal("generated conversation was used for sticky failover")
	}
	r.Header.Set("X-Api-Key", "first-account-key")
	const body = `{"metadata":{"conversation_id":"stable-id"}}`
	first := failoverConversation(r, []byte(body), key)
	r.Header.Set("X-Api-Key", "second-account-key")
	if first == "" || first == failoverConversation(r, []byte(body), key) {
		t.Fatal("pins were not scoped to the caller credential")
	}
}

func TestFailoverCaptureDoesNotRetryAfterLargeOrUncertainResponse(t *testing.T) {
	large := strings.Repeat("a", failoverRejectionLimit)
	output := httptest.NewRecorder()
	history := &historyWriter{ResponseWriter: output}
	writer := newFailoverCapture(history)
	if writer.Unwrap() != history {
		t.Fatal("response controller cannot reach original writer")
	}
	writer.Header().Set(failoverSignalHeader, "unavailable")
	writer.WriteHeader(http.StatusBadGateway)
	writer.WriteHeader(http.StatusOK)
	writer.noAuthorization = true
	_, _ = io.WriteString(writer, large)
	_, _ = io.WriteString(writer, "more")
	if writer.reason != "" || output.Code != 502 || output.Body.String() != large+"more" || !history.noAuthorization {
		t.Fatalf("large response was replayable or truncated: %d %q %d", output.Code, writer.reason, output.Body.Len())
	}
	for _, values := range [][]string{{"concurrency", "unavailable"}, {"concurrency"}} {
		header := http.Header{}
		for _, value := range values {
			header.Add(failoverSignalHeader, value)
		}
		if len(values) == 1 {
			header.Set("X-Newnoa-Outcome", "unknown")
		}
		if failoverRejection(429, header) != "" {
			t.Fatal("ambiguous result accepted")
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if waitForPrimaryRetry(ctx, time.Now().Add(time.Minute).UTC().Format(http.TimeFormat), 1) {
		t.Fatal("date-based retry ignored cancellation")
	}
}
