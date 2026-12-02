package network

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestGeminiHistoryOmitsInlineDataAndFileURI(t *testing.T) {
	const raw = `{"contents":[{"parts":[{"text":"keep"},{"inlineData":{"mimeType":"image/png","data":"fixture-binary"}},{"file_data":{"mime_type":"audio/ogg","file_uri":"private-file"}}]}]}`
	var body map[string]any
	if err := json.Unmarshal([]byte(raw), &body); err != nil {
		t.Fatal(err)
	}
	var attachments []map[string]any
	RedactGeminiHistory(body, &attachments)
	safe, _ := json.Marshal(body)
	if len(attachments) != 2 || strings.Contains(string(safe), "fixture-binary") || strings.Contains(string(safe), "private-file") ||
		!strings.Contains(string(safe), "keep") {
		t.Fatalf("unsafe or incomplete history %s: %v", safe, attachments)
	}
	stream := "data: " + raw + "\n\ndata: {\"inlineData\":{\"data\":\"truncated"
	redacted := GeminiHistoryResponse(stream)
	if strings.Contains(redacted, "fixture-binary") || strings.Contains(redacted, "private-file") ||
		strings.Contains(redacted, "truncated") || !strings.Contains(redacted, "keep") {
		t.Fatalf("unsafe or incomplete stream history %s", redacted)
	}
}

func TestGeminiHistoryRedactsDecodedMediaFields(t *testing.T) {
	const plain = `{ "candidates": [{ "content": {"parts":[{"text":"keep"}]}}] }`
	if history := GeminiHistoryResponse(plain); !json.Valid([]byte(history)) || !strings.Contains(history, `"text":"keep"`) {
		t.Fatal("text-only history changed")
	}
	const serialized = `{"candidates":[{"content":{"parts":[{"text":"keep"},{"inline\u0044ata":{"mimeType":"image/png","data":"private-media"}}]}}],"number":9007199254740993}`
	for _, tc := range []struct{ name, raw string }{
		{"JSON", serialized},
		{"stream", "data: " + serialized + "\n\n"},
		{"multiline stream", "data: " + strings.Replace(serialized, `,"number"`, ",\r\ndata: \"number\"", 1) + "\r\n\r\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := GeminiHistoryResponse(tc.raw)
			if strings.Contains(got, "private-media") || !strings.Contains(got, `"contentSaved":false`) ||
				!strings.Contains(got, "keep") || !strings.Contains(got, "9007199254740993") {
				t.Fatal("serialized media was kept or the ordinary response content was lost")
			}
		})
	}
}

func TestGeminiHistoryKeepsOnlyDecodedResponseFields(t *testing.T) {
	const raw = `{"candidates":[{"content":{"parts":[{"inlineData":{"data":"private-media"}}]}}],"candidates":[{"content":{"parts":[{"text":"keep"}]}}]}`
	got := GeminiHistoryResponse(raw)
	if strings.Contains(got, "private-media") || !strings.Contains(got, `"text":"keep"`) {
		t.Fatal("discarded JSON content appeared in normalized history")
	}
}

func TestGeminiHistoryRedactsMalformedMediaValue(t *testing.T) {
	const raw = `{"candidates":[{"content":{"parts":[{"text":"keep"},{"fileData":"private-media"}]}}]}`
	got := GeminiHistoryResponse(raw)
	if strings.Contains(got, "private-media") || !strings.Contains(got, `"contentSaved":false`) || !strings.Contains(got, "keep") {
		t.Fatal("malformed media value was kept or ordinary content was lost")
	}
}
