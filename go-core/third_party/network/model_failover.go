package network

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"mime"
	"net/http"
)

const ModelFailoverErrorLimit = 8192
const ModelFailoverNonceHeader = "X-Newnoa-Failover-Nonce"

// Bind continuation to the same caller payload, even when its model changes.
func ModelFailoverPayloadHash(path, beta string, raw []byte) string {
	var payload map[string]json.RawMessage
	if json.Unmarshal(raw, &payload) != nil || payload == nil {
		return ""
	}
	if path != GeminiModelsPath {
		delete(payload, "model")
	}
	encoded, err := json.Marshal(payload)
	if err != nil {
		return ""
	}
	digest := sha256.Sum256(append([]byte(path+"\n"+beta+"\n"), encoded...))
	return hex.EncodeToString(digest[:])
}

// Like FreeLLMAPI's fallback loop, distinguish explicit supplier refusals
// from failures where the supplier may already have produced a result.
func ModelFailoverUpstream(status int, header http.Header, body []byte) string {
	contentType, _, err := mime.ParseMediaType(header.Get("Content-Type"))
	if err != nil || contentType != "application/json" ||
		header.Get("X-Newnoa-Outcome") == "unknown" || len(body) > ModelFailoverErrorLimit {
		return ""
	}
	var envelope map[string]json.RawMessage
	if json.Unmarshal(body, &envelope) != nil {
		return ""
	}
	for _, field := range []string{"usage", "choices", "output", "data", "content", "candidates", "usageMetadata"} {
		if _, exists := envelope[field]; exists {
			return ""
		}
	}
	var detail struct {
		Code   json.RawMessage `json:"code"`
		Type   string          `json:"type"`
		Status string          `json:"status"`
	}
	if json.Unmarshal(envelope["error"], &detail) != nil {
		return ""
	}
	var code string
	_ = json.Unmarshal(detail.Code, &code)
	for _, code := range []string{code, detail.Type, detail.Status} {
		switch code {
		case "insufficient_balance", "insufficient_quota":
			if status == http.StatusPaymentRequired || status == http.StatusTooManyRequests {
				return "upstream-balance"
			}
		case "rate_limit_error", "rate_limit_exceeded", "RESOURCE_EXHAUSTED":
			if status == http.StatusTooManyRequests {
				return "concurrency"
			}
		case "overloaded_error":
			if status == http.StatusServiceUnavailable || status == 529 {
				return "unavailable"
			}
		}
	}
	return ""
}
