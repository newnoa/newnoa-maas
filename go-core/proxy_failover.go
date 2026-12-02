package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"mime"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	peernet "github.com/newnoa/newnoa-maas/go-server/network"
	"newnoa/desktop/core/internal/jsonsplice"
)

const (
	failoverSignalHeader   = "X-Newnoa-Failover"
	failoverRejectionLimit = 8 << 10
	maxPrimaryAttempts     = 3
	maxPrimaryRetryDelay   = 10 * time.Second
)

type failoverAttemptContext struct{}
type generatedHistoryConversation struct{}

func failoverNonce(ctx context.Context) string {
	nonce, _ := ctx.Value(failoverAttemptContext{}).(string)
	return nonce
}

func markFailoverRejection(ctx context.Context, w http.ResponseWriter, reason string) {
	if ctx.Value(failoverAttemptContext{}) != nil && ctx.Err() == nil && reason != "" {
		w.Header().Set(failoverSignalHeader, reason)
	}
}

func failoverRejection(status int, header http.Header) string {
	if header.Get("X-Newnoa-Outcome") == "unknown" || len(header.Values(failoverSignalHeader)) != 1 {
		return ""
	}
	reason := header.Get(failoverSignalHeader)
	switch reason {
	case "concurrency":
		if status == http.StatusTooManyRequests || status == http.StatusRequestTimeout {
			return reason
		}
	case "points":
		if status == http.StatusPaymentRequired {
			return reason
		}
	case "upstream-balance":
		if status == http.StatusPaymentRequired || status == http.StatusBadGateway || status == http.StatusTooManyRequests {
			return reason
		}
	case "unavailable":
		if status == http.StatusServiceUnavailable || status == http.StatusBadGateway {
			return reason
		}
	}
	return ""
}

func waitForPrimaryRetry(ctx context.Context, retryAfter string, attempt int) bool {
	delay := time.Duration(attempt) * 250 * time.Millisecond
	if seconds, err := strconv.ParseUint(retryAfter, 10, 64); err == nil {
		delay = max(delay, time.Duration(min(seconds, uint64(maxPrimaryRetryDelay/time.Second)))*time.Second)
	} else if retryAt, err := http.ParseTime(retryAfter); err == nil {
		delay = min(max(delay, time.Until(retryAt)), maxPrimaryRetryDelay)
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return ctx.Err() == nil
	}
}

// Stream successful responses directly. Hold only a bounded, explicitly
// classified refusal until the caller decides whether to try a backup.
type failoverCapture struct {
	output          http.ResponseWriter
	header          http.Header
	body            bytes.Buffer
	status          int
	reason          string
	committed       bool
	noAuthorization bool
}

func newFailoverCapture(output http.ResponseWriter) *failoverCapture {
	return &failoverCapture{output: output, header: output.Header().Clone()}
}

func (w *failoverCapture) Unwrap() http.ResponseWriter { return w.output }

func (w *failoverCapture) Header() http.Header {
	if w.committed {
		return w.output.Header()
	}
	return w.header
}

func (w *failoverCapture) WriteHeader(status int) {
	if w.status != 0 {
		return
	}
	w.status = status
	w.reason = failoverRejection(status, w.header)
	if w.reason == "" {
		w.release()
	}
}

func (w *failoverCapture) Write(data []byte) (int, error) {
	if w.status == 0 {
		w.WriteHeader(http.StatusOK)
	}
	if !w.committed && w.body.Len()+len(data) <= failoverRejectionLimit {
		return w.body.Write(data)
	}
	w.release()
	return w.output.Write(data)
}

func (w *failoverCapture) Flush() {
	if w.status == 0 {
		w.WriteHeader(http.StatusOK)
	}
	if w.committed {
		_ = http.NewResponseController(w.output).Flush()
	}
}

func (w *failoverCapture) release() {
	if w.committed || w.status == 0 {
		return
	}
	w.committed, w.reason = true, ""
	header := w.output.Header()
	clear(header)
	for key, values := range w.header {
		header[key] = values
	}
	header.Del(failoverSignalHeader)
	if history, ok := w.output.(*historyWriter); ok && w.noAuthorization {
		history.noAuthorization = true
	}
	w.output.WriteHeader(w.status)
	if w.body.Len() != 0 {
		_, _ = w.output.Write(w.body.Bytes())
	}
}

func failoverRequestedModel(r *http.Request, raw []byte) string {
	if gemini, ok := peernet.ParseGeminiRequest(r.Method, r.URL); ok && gemini.IsInference() {
		return gemini.Model
	}
	if r.URL.RawQuery != "" || r.URL.ForceQuery {
		return ""
	}
	switch r.URL.Path {
	case "/v1/chat/completions", "/v1/responses", "/v1/messages":
	default:
		return ""
	}
	root, ok := jsonsplice.Root(raw)
	if !ok {
		return ""
	}
	// Response IDs and conversation handles belong to the original upstream.
	for _, name := range []string{"previous_response_id", "conversation"} {
		if span, exists := jsonsplice.Field(raw, root, name); exists && !bytes.Equal(raw[span.Start:span.End], []byte("null")) {
			return ""
		}
	}
	model, _ := jsonsplice.StringField(raw, root, "model")
	return model
}

func failoverModelRequest(r *http.Request, raw []byte, target string) (*http.Request, bool) {
	if !nodePattern.MatchString(target) {
		return nil, false
	}
	next := r.Clone(r.Context())
	if gemini, ok := peernet.ParseGeminiRequest(r.Method, r.URL); ok && gemini.IsInference() {
		u, ok := peernet.GeminiGenerateTarget(target, gemini.Operation == peernet.GeminiStreamGenerateContent)
		if !ok {
			return nil, false
		}
		next.URL.Path, next.URL.RawQuery = u.Path, u.RawQuery
	} else {
		root, ok := jsonsplice.Root(raw)
		if !ok {
			return nil, false
		}
		span, ok := jsonsplice.Field(raw, root, "model")
		if !ok {
			return nil, false
		}
		encoded, _ := json.Marshal(target)
		var err error
		raw, err = jsonsplice.ReplaceRaw(raw, span, encoded)
		if err != nil {
			return nil, false
		}
		var check struct {
			Model string `json:"model"`
		}
		if json.Unmarshal(raw, &check) != nil || check.Model != target {
			return nil, false
		}
	}
	if int64(len(raw)) > inferenceRequestLimit(next.URL.Path) {
		return nil, false
	}
	setInferenceBody(next, raw)
	return next, true
}

type failoverCandidate struct {
	KeyID string      `json:"keyId"`
	Model hostedModel `json:"model"`
}

type failoverPlan struct {
	Enabled     bool                `json:"enabled"`
	SkipPrimary bool                `json:"skipPrimary"`
	SourceID    string              `json:"sourceId"`
	Candidates  []failoverCandidate `json:"candidates"`
}

func (c *core) requestFailoverPlan(r *http.Request, model string) (failoverPlan, bool) {
	if _, err := controlBase(c.control); err != nil {
		return failoverPlan{}, false
	}
	raw, _ := json.Marshal(map[string]string{"model": model})
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost,
		strings.TrimRight(c.control, "/")+"/api/v1/client/model-failover/plan", bytes.NewReader(raw))
	if err != nil {
		return failoverPlan{}, false
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", r.Header.Get("Authorization"))
	req.Header.Set("X-Api-Key", r.Header.Get("X-Api-Key"))
	res, err := connectorControlClient().Do(req)
	if err != nil {
		return failoverPlan{}, false
	}
	defer res.Body.Close()
	var plan failoverPlan
	if res.StatusCode != http.StatusOK || json.NewDecoder(io.LimitReader(res.Body, 32<<10)).Decode(&plan) != nil ||
		!plan.Enabled || !nodePattern.MatchString(plan.SourceID) || len(plan.Candidates) > 5 {
		return failoverPlan{}, false
	}
	return plan, true
}

type failoverPin struct {
	candidate failoverCandidate
	expires   time.Time
}

type failoverConversations struct {
	mu   sync.Mutex
	pins map[string]failoverPin
}

func (s *failoverConversations) get(key string) failoverCandidate {
	if key == "" {
		return failoverCandidate{}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	pin := s.pins[key]
	if !pin.expires.After(time.Now()) {
		delete(s.pins, key)
		return failoverCandidate{}
	}
	return pin.candidate
}

func (s *failoverConversations) set(key string, candidate failoverCandidate) {
	if key == "" {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if candidate.KeyID == "" {
		delete(s.pins, key)
		return
	}
	now := time.Now()
	if len(s.pins) >= 2048 {
		for existing, pin := range s.pins {
			if !pin.expires.After(now) {
				delete(s.pins, existing)
			}
		}
		if len(s.pins) >= 2048 {
			return
		}
	}
	s.pins[key] = failoverPin{candidate, now.Add(30 * time.Minute)}
}

func failoverConversation(r *http.Request, raw []byte, source string) string {
	var body struct {
		Metadata struct {
			ConversationID string `json:"conversation_id"`
		} `json:"metadata"`
	}
	_ = json.Unmarshal(raw, &body)
	conversation := r.Header.Get("session_id")
	if !nodePattern.MatchString(conversation) {
		conversation = body.Metadata.ConversationID
	}
	if conversation == "" && r.Context().Value(generatedHistoryConversation{}) == nil {
		conversation = r.Header.Get("X-Newnoa-Conversation-Id")
	}
	if conversation == "" || len(conversation) > 200 {
		return ""
	}
	return hash([]byte(r.Header.Get("X-Api-Key") + "\n" + source + "\n" + conversation))
}

func failoverCompatible(r *http.Request, raw []byte, model hostedModel) bool {
	if gemini, ok := peernet.ParseGeminiRequest(r.Method, r.URL); ok && gemini.IsInference() {
		return peernet.GeminiUpstreamProtocol(model.InferencePath, "llm") != "" &&
			peernet.ValidateGeminiMedia(raw, model.SupportsImages, model.SupportsAudio, model.SupportsVideo) == nil
	}
	return r.URL.Path == model.InferencePath
}

func (c *core) withModelFailover(next http.Handler) http.Handler {
	conversations := failoverConversations{pins: make(map[string]failoverPin)}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.Body == nil || r.Header.Get("X-Api-Key") == "" ||
			!strings.HasPrefix(r.Header.Get("Authorization"), "Bearer ses_") || r.Header.Get("Content-Encoding") != "" ||
			r.Header.Get("Content-Digest") != "" || r.Header.Get("Digest") != "" || r.Header.Get("Content-MD5") != "" {
			next.ServeHTTP(w, r)
			return
		}
		if contentType := r.Header.Get("Content-Type"); contentType != "" {
			mediaType, _, err := mime.ParseMediaType(contentType)
			if err != nil || mediaType != "application/json" {
				next.ServeHTTP(w, r)
				return
			}
		}
		gemini, validGemini := peernet.ParseGeminiRequest(r.Method, r.URL)
		if r.URL.Path != "/v1/chat/completions" && r.URL.Path != "/v1/responses" &&
			r.URL.Path != "/v1/messages" && !gemini.IsInference() {
			next.ServeHTTP(w, r)
			return
		}
		raw, err := readInferenceBody(r)
		if err != nil {
			if validGemini {
				peernet.WriteGeminiError(w, http.StatusRequestEntityTooLarge, "Request too large")
			} else {
				http.Error(w, "request too large", http.StatusRequestEntityTooLarge)
			}
			return
		}
		model := failoverRequestedModel(r, raw)
		if model == "" || len(model) > 200 {
			next.ServeHTTP(w, r)
			return
		}
		c.proxySessionMu.RLock()
		current, sessionCtx := c.proxySession, c.proxySessionContext
		c.proxySessionMu.RUnlock()
		if sessionCtx != nil {
			if "Bearer "+current != r.Header.Get("Authorization") {
				next.ServeHTTP(w, r)
				return
			}
			ctx, cancel := context.WithCancel(r.Context())
			defer cancel()
			stop := context.AfterFunc(sessionCtx, cancel)
			defer stop()
			r = r.WithContext(ctx)
		}
		plan, enabled := c.requestFailoverPlan(r, model)
		if !enabled {
			next.ServeHTTP(w, r)
			return
		}
		nonce := ""
		if r.Header.Get("Idempotency-Key") != "" {
			nonce = uuid.NewString()
		}
		r = r.WithContext(context.WithValue(r.Context(), failoverAttemptContext{}, nonce))
		conversation := failoverConversation(r, raw, plan.SourceID)
		pin := conversations.get(conversation)
		tryBackup := func(candidate failoverCandidate) (*failoverCapture, bool) {
			if !nodePattern.MatchString(candidate.KeyID) || !failoverCompatible(r, raw, candidate.Model) || r.Context().Err() != nil {
				return nil, false
			}
			out, ok := failoverModelRequest(r, raw, candidate.Model.ID)
			if !ok {
				return nil, false
			}
			var credentials struct {
				Secret string `json:"secret"`
			}
			err := c.controlRemote(r.Context(), "/me/api-keys/"+candidate.KeyID+"/copy-secret",
				r.Header.Get("Authorization"), map[string]any{}, &credentials)
			if err != nil || !validAPIKey(credentials.Secret) {
				return nil, false
			}
			out.Header.Set("X-Api-Key", credentials.Secret)
			// The API deduplicates at account scope. Keep the caller's key so
			// a later primary recovery cannot replay a completed backup.
			writer := newFailoverCapture(w)
			next.ServeHTTP(writer, out)
			if writer.reason == "" {
				if writer.status >= http.StatusOK && writer.status < http.StatusMultipleChoices {
					conversations.set(conversation, candidate)
				}
				writer.release()
				return writer, true
			}
			return writer, false
		}
		var refusal *failoverCapture
		tried := ""
		hadPin := false
		for _, candidate := range plan.Candidates {
			if candidate.KeyID == pin.KeyID && candidate.Model.ID == pin.Model.ID {
				hadPin = true
				if attempt, done := tryBackup(candidate); done {
					return
				} else if attempt != nil {
					refusal, tried = attempt, candidate.KeyID
				}
				conversations.set(conversation, failoverCandidate{})
				break
			}
		}
		if !plan.SkipPrimary && !hadPin {
			for attempt := 1; attempt <= maxPrimaryAttempts; attempt++ {
				if r.Context().Err() != nil {
					return
				}
				request := r.Clone(r.Context())
				setInferenceBody(request, raw)
				primary := newFailoverCapture(w)
				next.ServeHTTP(primary, request)
				if primary.reason == "" {
					primary.release()
					return
				}
				refusal = primary
				if attempt == maxPrimaryAttempts || (primary.reason != "concurrency" && primary.reason != "unavailable") {
					break
				}
				if !waitForPrimaryRetry(r.Context(), primary.header.Get("Retry-After"), attempt) {
					return
				}
			}
		}
		for _, candidate := range plan.Candidates {
			if candidate.KeyID == tried {
				continue
			}
			if attempt, done := tryBackup(candidate); done {
				return
			} else if refusal == nil && attempt != nil {
				refusal = attempt
			}
		}
		if r.Context().Err() != nil {
			return
		}
		if refusal != nil {
			refusal.release()
		} else if validGemini {
			peernet.WriteGeminiError(w, http.StatusPaymentRequired, "No authorized backup model is available")
		} else {
			http.Error(w, "No authorized backup model is available", http.StatusPaymentRequired)
		}
	})
}
