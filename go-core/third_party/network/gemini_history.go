package network

import (
	"encoding/json"
	"io"
	"strings"
)

// RedactGeminiHistory mutates a capture-only copy, never the live request.
func RedactGeminiHistory(value any, attachments *[]map[string]any) {
	switch v := value.(type) {
	case []any:
		for _, item := range v {
			RedactGeminiHistory(item, attachments)
		}
	case map[string]any:
		for _, field := range []string{"inlineData", "inline_data", "fileData", "file_data"} {
			value, present := v[field]
			if !present {
				continue
			}
			media, _ := value.(map[string]any)
			mime, _ := media["mimeType"].(string)
			if mime == "" {
				mime, _ = media["mime_type"].(string)
			}
			replacement := map[string]any{"contentSaved": false}
			mime = strings.TrimSpace(mime)
			kind, subtype, shaped := strings.Cut(mime, "/")
			if shaped && len(mime) <= 120 && subtype != "" && !strings.ContainsAny(mime, " \t\r\n") {
				replacement["mimeType"] = mime
			}
			v[field] = replacement
			if attachments != nil && len(*attachments) < 100 {
				switch kind {
				case "image", "audio", "video":
				default:
					kind = "document"
				}
				row := map[string]any{"type": kind, "contentSaved": false}
				if safe, exists := replacement["mimeType"]; exists {
					row["mime"] = safe
				}
				*attachments = append(*attachments, row)
			}
		}
		for _, item := range v {
			RedactGeminiHistory(item, attachments)
		}
	}
}

func redactGeminiHistoryJSON(raw string) string {
	const unavailable = `{"contentSaved":false}`
	decoder := json.NewDecoder(strings.NewReader(raw))
	decoder.UseNumber()
	var value map[string]any
	if decoder.Decode(&value) != nil || value == nil {
		return unavailable
	}
	if _, err := decoder.Token(); err != io.EOF {
		return unavailable
	}
	RedactGeminiHistory(value, nil)
	result, err := json.Marshal(value)
	if err != nil {
		return unavailable
	}
	return string(result)
}

func GeminiHistoryResponse(raw string) string {
	if strings.TrimSpace(raw) == "" {
		return raw
	}
	stream := strings.NewReplacer("\r\n", "\n", "\r", "\n").Replace(raw)
	if !strings.HasPrefix(stream, "data:") && !strings.Contains(stream, "\ndata:") {
		return redactGeminiHistoryJSON(raw)
	}
	// Redact assembled SSE event data so escaped JSON keys and multiline payloads
	// receive the same treatment as a non-streaming response.
	var clean strings.Builder
	var event strings.Builder
	var dataPresent bool
	flush := func() {
		if !dataPresent {
			return
		}
		clean.WriteString("data: ")
		clean.WriteString(redactGeminiHistoryJSON(event.String()))
		clean.WriteString("\n\n")
		event.Reset()
		dataPresent = false
	}
	for line := range strings.SplitSeq(stream, "\n") {
		if line == "" {
			flush()
		} else if data, ok := strings.CutPrefix(line, "data:"); ok {
			if dataPresent {
				event.WriteByte('\n')
			}
			event.WriteString(strings.TrimPrefix(data, " "))
			dataPresent = true
		}
	}
	flush()
	return clean.String()
}
