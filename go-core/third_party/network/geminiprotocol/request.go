package geminiprotocol

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"regexp"
	"strings"
)

const (
	ChatCompletions = "/v1/chat/completions"
	Responses       = "/v1/responses"
	Messages        = "/v1/messages"
)

var (
	ErrUnsupported = errors.New("unsupported Gemini protocol feature")
	ErrMalformed   = errors.New("invalid Gemini protocol data")
	toolName       = regexp.MustCompile("^[A-Za-z_][A-Za-z0-9_.:-]{0,63}$")
	imageType      = regexp.MustCompile("^image/(?:png|jpeg|gif|webp)$")
)

type object = map[string]any

func decode(raw []byte) (object, error) {
	var value object
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err := dec.Decode(&value); err != nil || value == nil {
		return nil, ErrMalformed
	}
	if err := dec.Decode(new(any)); err != io.EOF {
		return nil, ErrMalformed
	}
	return value, nil
}

func asObject(value any) object {
	result, _ := value.(map[string]any)
	return result
}

func asArray(value any) []any {
	result, _ := value.([]any)
	return result
}

func asString(value any) string {
	result, _ := value.(string)
	return result
}

func supportedProtocol(protocol string) bool {
	return protocol == ChatCompletions || protocol == Responses || protocol == Messages
}

func unsupported(field string) error {
	return fmt.Errorf("%w: %s", ErrUnsupported, field)
}

type messagePart struct {
	kind, text, name, id, mime string
	data                       object
}

type conversation struct {
	role  string
	parts []messagePart
}

// PrepareRequest converts a REST generateContent JSON request for an authorized upstream model.
// The model name in the request path is authoritative, and any matching body name is discarded.
func PrepareRequest(body []byte, upstreamProtocol, publicModel, upstreamModel string, stream bool) ([]byte, error) {
	if !supportedProtocol(upstreamProtocol) {
		return nil, unsupported("upstream protocol")
	}
	if upstreamModel == "" {
		return nil, ErrMalformed
	}
	in, err := decode(body)
	if err != nil {
		return nil, err
	}
	for field := range in {
		switch field {
		case "model":
			if in[field] != publicModel && in[field] != "models/"+publicModel {
				return nil, ErrMalformed
			}
		case "contents", "systemInstruction", "generationConfig", "tools", "toolConfig":
		default:
			return nil, unsupported("request field")
		}
	}
	system, err := systemText(in["systemInstruction"])
	if err != nil {
		return nil, err
	}
	turns, err := conversationParts(in["contents"])
	if err != nil {
		return nil, err
	}
	out := object{"model": upstreamModel, "stream": stream}
	switch upstreamProtocol {
	case ChatCompletions:
		out["messages"] = chatTurns(system, turns)
		if stream {
			out["stream_options"] = object{"include_usage": true}
		}
	case Responses:
		out["input"] = responseTurns(turns)
		if system != "" {
			out["instructions"] = system
		}
	case Messages:
		out["messages"] = anthropicTurns(turns)
		out["max_tokens"] = 4096
		if system != "" {
			out["system"] = system
		}
	}
	if err = generationConfig(out, in["generationConfig"], upstreamProtocol, stream); err != nil {
		return nil, err
	}
	if err = addTools(out, in["tools"], upstreamProtocol); err != nil {
		return nil, err
	}
	if err = toolChoice(out, in["toolConfig"], upstreamProtocol); err != nil {
		return nil, err
	}
	return json.Marshal(out)
}

func systemText(value any) (string, error) {
	if value == nil {
		return "", nil
	}
	system := asObject(value)
	if system == nil {
		return "", ErrMalformed
	}
	// Gemini identifies the system instruction by its field. agy sets its Content role to user.
	switch system["role"] {
	case nil, "", "user", "model", "system":
	default:
		return "", ErrMalformed
	}
	for field := range system {
		if field != "role" && field != "parts" {
			return "", unsupported("system instruction")
		}
	}
	parts := asArray(system["parts"])
	if len(parts) == 0 {
		return "", ErrMalformed
	}
	text := make([]string, 0, len(parts))
	for _, part := range parts {
		p := asObject(part)
		value, ok := p["text"].(string)
		if !ok || len(p) != 1 {
			return "", unsupported("system instruction part")
		}
		text = append(text, value)
	}
	return strings.Join(text, "\n"), nil
}

func conversationParts(value any) ([]conversation, error) {
	rows := asArray(value)
	if len(rows) == 0 {
		return nil, ErrMalformed
	}
	turns := make([]conversation, 0, len(rows))
	pending := make(map[string][]string)
	seen := make(map[string]string)
	for rowIndex, row := range rows {
		content := asObject(row)
		role := asString(content["role"])
		if role == "" && content["role"] == nil {
			role = "user"
		}
		if role != "user" && role != "model" {
			return nil, ErrMalformed
		}
		for field := range content {
			if field != "role" && field != "parts" {
				return nil, unsupported("content field")
			}
		}
		fields := asArray(content["parts"])
		if len(fields) == 0 {
			return nil, ErrMalformed
		}
		for partIndex, value := range fields {
			part, err := parsePart(asObject(value), role)
			if err != nil {
				return nil, err
			}
			switch part.kind {
			case "call":
				if part.id == "" {
					part.id = fmt.Sprintf("call_newnoa_%d_%d", rowIndex, partIndex)
				}
				if _, listed := seen[part.id]; listed {
					return nil, ErrMalformed
				}
				seen[part.id] = part.name
				pending[part.name] = append(pending[part.name], part.id)
			case "result":
				queue := pending[part.name]
				if part.id == "" && len(queue) != 0 {
					part.id = queue[0]
				}
				found := false
				for i, id := range queue {
					if part.id == id {
						pending[part.name] = append(queue[:i], queue[i+1:]...)
						found = true
						break
					}
				}
				if !found {
					return nil, ErrMalformed
				}
			}
			if part.kind != "thought" {
				turnRole := role
				// agy emits tool responses with the model role. Their content still
				// represents a tool result and must be sent to Anthropic as user input.
				if part.kind == "result" {
					turnRole = "user"
				}
				if len(turns) == 0 || turns[len(turns)-1].role != turnRole {
					turns = append(turns, conversation{role: turnRole})
				}
				turn := &turns[len(turns)-1]
				turn.parts = append(turn.parts, part)
			}
		}
	}
	if len(turns) == 0 {
		return nil, ErrMalformed
	}
	return turns, nil
}

func parsePart(value object, role string) (messagePart, error) {
	if len(value) == 0 {
		return messagePart{}, ErrMalformed
	}
	for field := range value {
		switch field {
		case "text", "thought", "thoughtSignature", "inlineData", "functionCall", "functionResponse":
		default:
			return messagePart{}, unsupported("content part")
		}
	}
	if sig, exists := value["thoughtSignature"]; exists {
		if _, ok := sig.(string); !ok || role != "model" {
			return messagePart{}, ErrMalformed
		}
	}
	if thought, exists := value["thought"]; exists {
		if _, ok := thought.(bool); !ok || role != "model" {
			return messagePart{}, ErrMalformed
		}
	}
	var part messagePart
	count := 0
	for _, field := range []string{"text", "inlineData", "functionCall", "functionResponse"} {
		v, exists := value[field]
		if !exists {
			continue
		}
		count++
		switch field {
		case "text":
			text, ok := v.(string)
			if !ok {
				return part, ErrMalformed
			}
			part = messagePart{kind: "text", text: text}
			if value["thought"] == true {
				part.kind = "thought"
			}
		case "inlineData":
			inline := asObject(v)
			mime, data := asString(inline["mimeType"]), asString(inline["data"])
			if role != "user" || !imageType.MatchString(mime) {
				return part, unsupported("inline media")
			}
			// Reject fields and data URLs that would change the upstream media interpretation.
			if len(inline) != 2 || data == "" || !validBase64(data) {
				return part, ErrMalformed
			}
			part = messagePart{kind: "image", mime: mime, text: data}
		case "functionCall", "functionResponse":
			item := asObject(v)
			name := asString(item["name"])
			part = messagePart{name: name, id: asString(item["id"])}
			if !toolName.MatchString(name) || len(part.id) > 128 || strings.ContainsAny(part.id, " \r\n\t") {
				return part, ErrMalformed
			}
			part.kind, part.data = "call", asObject(item["args"])
			if field == "functionResponse" {
				part.kind, part.data = "result", asObject(item["response"])
			}
			if part.kind == "call" && role != "model" || part.data == nil {
				return part, ErrMalformed
			}
			for k, v := range item {
				if k == "id" {
					if _, ok := v.(string); !ok {
						return part, ErrMalformed
					}
				} else if k != "name" && !(part.kind == "call" && k == "args" || part.kind == "result" && k == "response") {
					return part, unsupported("function part field")
				}
			}
		}
	}
	if count != 1 {
		return part, ErrMalformed
	}
	return part, nil
}

func validBase64(value string) bool {
	_, err := io.Copy(io.Discard, base64.NewDecoder(base64.StdEncoding.Strict(), strings.NewReader(value)))
	return err == nil
}

func encodedObject(value object) string {
	raw, _ := json.Marshal(value)
	return string(raw)
}

func dataURL(part messagePart) string { return "data:" + part.mime + ";base64," + part.text }

func chatTurns(system string, turns []conversation) []any {
	messages := []any{}
	if system != "" {
		messages = append(messages, object{"role": "system", "content": system})
	}
	for _, turn := range turns {
		var content, calls []any
		role := "user"
		if turn.role == "model" {
			role = "assistant"
		}
		flush := func() {
			if len(content)+len(calls) == 0 {
				return
			}
			msg := object{"role": role}
			if len(content) != 0 {
				msg["content"] = content
			} else {
				msg["content"] = nil
			}
			if len(calls) != 0 {
				msg["tool_calls"] = calls
			}
			messages = append(messages, msg)
			content, calls = nil, nil
		}
		for _, p := range turn.parts {
			switch p.kind {
			case "text":
				content = append(content, object{"type": "text", "text": p.text})
			case "image":
				content = append(content, object{"type": "image_url", "image_url": object{"url": dataURL(p)}})
			case "call":
				calls = append(calls, object{"id": p.id, "type": "function", "function": object{"name": p.name, "arguments": encodedObject(p.data)}})
			case "result":
				flush()
				messages = append(messages, object{"role": "tool", "tool_call_id": p.id, "content": encodedObject(p.data)})
			}
		}
		flush()
	}
	return messages
}

func responseTurns(turns []conversation) []any {
	rows := []any{}
	for _, turn := range turns {
		var parts []any
		role, textType := "user", "input_text"
		if turn.role == "model" {
			role, textType = "assistant", "output_text"
		}
		flush := func() {
			if len(parts) > 0 {
				rows = append(rows, object{"role": role, "content": parts})
				parts = nil
			}
		}
		for _, p := range turn.parts {
			switch p.kind {
			case "text":
				text := object{"type": textType, "text": p.text}
				if textType == "output_text" {
					text["annotations"] = []any{}
				}
				parts = append(parts, text)
			case "image":
				parts = append(parts, object{"type": "input_image", "image_url": dataURL(p), "detail": "auto"})
			case "call":
				flush()
				rows = append(rows, object{"type": "function_call", "call_id": p.id, "name": p.name, "arguments": encodedObject(p.data)})
			case "result":
				flush()
				rows = append(rows, object{"type": "function_call_output", "call_id": p.id, "output": encodedObject(p.data)})
			}
		}
		flush()
	}
	return rows
}

func anthropicTurns(turns []conversation) []any {
	messages := []any{}
	for _, turn := range turns {
		role := "user"
		if turn.role == "model" {
			role = "assistant"
		}
		content := []any{}
		for _, p := range turn.parts {
			switch p.kind {
			case "text":
				content = append(content, object{"type": "text", "text": p.text})
			case "image":
				content = append(content, object{"type": "image", "source": object{"type": "base64", "media_type": p.mime, "data": p.text}})
			case "call":
				content = append(content, object{"type": "tool_use", "id": p.id, "name": p.name, "input": p.data})
			case "result":
				content = append(content, object{"type": "tool_result", "tool_use_id": p.id, "content": encodedObject(p.data)})
			}
		}
		if len(messages) > 0 {
			last := asObject(messages[len(messages)-1])
			if last["role"] == role {
				last["content"] = append(asArray(last["content"]), content...)
				continue
			}
		}
		messages = append(messages, object{"role": role, "content": content})
	}
	return messages
}
