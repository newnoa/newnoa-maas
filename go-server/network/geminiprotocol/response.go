package geminiprotocol

import (
	"encoding/json"
	"strings"
)

const maxEvidenceTokens = 1_000_000_000

func failReason(reason string) (string, error) {
	switch reason {
	case "stop", "tool_calls", "function_call", "end_turn", "stop_sequence", "tool_use", "completed":
		return "STOP", nil
	case "length", "max_tokens", "max_output_tokens":
		return "MAX_TOKENS", nil
	case "content_filter", "refusal":
		return "SAFETY", nil
	case "pause_turn":
		return "OTHER", nil
	default:
		return "", ErrMalformed
	}
}

func textPart(value string, thought bool) object {
	p := object{"text": value}
	if thought {
		p["thought"] = true
	}
	return p
}

func makeCall(id, name string, args object) (object, error) {
	if id == "" || len(id) > 128 || strings.ContainsAny(id, " \r\n\t") || !toolName.MatchString(name) || args == nil {
		return nil, ErrMalformed
	}
	return object{"functionCall": object{"id": id, "name": name, "args": args}}, nil
}

func rawCall(id, name, raw string) (object, error) {
	args, err := decode([]byte(raw))
	if err != nil {
		return nil, err
	}
	return makeCall(id, name, args)
}

func candidate(index int, parts []any, finish string) object {
	row := object{"index": index}
	if len(parts) > 0 {
		row["content"] = object{"role": "model", "parts": parts}
	}
	if finish != "" {
		row["finishReason"] = finish
	}
	return row
}

func resultJSON(model string, candidates []any, tokens object) ([]byte, error) {
	result := object{"modelVersion": model}
	if len(candidates) > 0 {
		result["candidates"] = candidates
	}
	if len(tokens) > 0 {
		result["usageMetadata"] = tokens
	}
	return json.Marshal(result)
}

// TranslateResponse translates a complete successful response. Provider error envelopes must be
// handled at the HTTP boundary and are deliberately not repeated to the caller.
func TranslateResponse(body []byte, upstreamProtocol, publicModel string) ([]byte, error) {
	if !supportedProtocol(upstreamProtocol) {
		return nil, unsupported("upstream protocol")
	}
	root, err := decode(body)
	if err != nil || root["error"] != nil {
		return nil, ErrMalformed
	}
	var candidates []any
	switch upstreamProtocol {
	case ChatCompletions:
		rows := asArray(root["choices"])
		if len(rows) == 0 || len(rows) > 8 {
			return nil, ErrMalformed
		}
		seen := map[int]bool{}
		for _, value := range rows {
			choice := asObject(value)
			index, ok := nonnegativeIndex(choice["index"], 7)
			if !ok || seen[index] {
				return nil, ErrMalformed
			}
			seen[index] = true
			finish, err := failReason(asString(choice["finish_reason"]))
			if err != nil {
				return nil, err
			}
			parts, err := chatMessageParts(asObject(choice["message"]))
			if err != nil {
				return nil, err
			}
			candidates = append(candidates, candidate(index, parts, finish))
		}
	case Responses:
		finish, err := responsesFinish(root)
		if err != nil {
			return nil, err
		}
		parts, err := responsesParts(asArray(root["output"]))
		if err != nil {
			return nil, err
		}
		candidates = []any{candidate(0, parts, finish)}
	case Messages:
		finish, err := failReason(asString(root["stop_reason"]))
		if err != nil {
			return nil, err
		}
		parts, err := messagesParts(asArray(root["content"]))
		if err != nil {
			return nil, err
		}
		candidates = []any{candidate(0, parts, finish)}
	}
	var usage usageEvidence
	if err := usage.update(asObject(root["usage"]), upstreamProtocol); err != nil {
		return nil, err
	}
	return resultJSON(publicModel, candidates, usage.fields(upstreamProtocol))
}

func nonnegativeIndex(value any, max int) (int, bool) {
	n, ok := value.(json.Number)
	if !ok {
		return 0, false
	}
	i, err := n.Int64()
	return int(i), err == nil && i >= 0 && i <= int64(max)
}

func chatMessageParts(message object) ([]any, error) {
	if message == nil {
		return nil, ErrMalformed
	}
	parts := []any{}
	if text := asString(message["reasoning_content"]); text != "" {
		parts = append(parts, textPart(text, true))
	}
	if text := asString(message["content"]); text != "" {
		parts = append(parts, textPart(text, false))
	}
	if text := asString(message["refusal"]); text != "" {
		parts = append(parts, textPart(text, false))
	}
	for _, item := range asArray(message["tool_calls"]) {
		call := asObject(item)
		if call["type"] != "function" {
			return nil, ErrMalformed
		}
		f := asObject(call["function"])
		part, err := rawCall(asString(call["id"]), asString(f["name"]), asString(f["arguments"]))
		if err != nil {
			return nil, err
		}
		parts = append(parts, part)
	}
	if fn := asObject(message["function_call"]); fn != nil {
		part, err := rawCall("call_newnoa_legacy_0", asString(fn["name"]), asString(fn["arguments"]))
		if err != nil {
			return nil, err
		}
		parts = append(parts, part)
	}
	return parts, nil
}

func responsesFinish(response object) (string, error) {
	if response["status"] == "incomplete" {
		return failReason(asString(asObject(response["incomplete_details"])["reason"]))
	}
	if response["status"] != "completed" {
		return "", ErrMalformed
	}
	for _, item := range asArray(response["output"]) {
		for _, value := range asArray(asObject(item)["content"]) {
			if asObject(value)["type"] == "refusal" {
				return "SAFETY", nil
			}
		}
	}
	return "STOP", nil
}

func responsesParts(rows []any) ([]any, error) {
	var parts []any
	for _, item := range rows {
		row := asObject(item)
		switch row["type"] {
		case "message":
			for _, value := range asArray(row["content"]) {
				field := asObject(value)
				switch field["type"] {
				case "output_text":
					parts = append(parts, textPart(asString(field["text"]), false))
				case "refusal":
					parts = append(parts, textPart(asString(field["refusal"]), false))
				default:
					return nil, unsupported("response content")
				}
			}
		case "function_call":
			part, err := rawCall(asString(row["call_id"]), asString(row["name"]), asString(row["arguments"]))
			if err != nil {
				return nil, err
			}
			parts = append(parts, part)
		case "reasoning":
			for _, value := range asArray(row["summary"]) {
				if field := asObject(value); field["type"] == "summary_text" {
					parts = append(parts, textPart(asString(field["text"]), true))
				}
			}
		default:
			return nil, unsupported("response item")
		}
	}
	return parts, nil
}

func messagesParts(rows []any) ([]any, error) {
	var parts []any
	for _, value := range rows {
		row := asObject(value)
		switch row["type"] {
		case "text":
			parts = append(parts, textPart(asString(row["text"]), false))
		case "thinking":
			parts = append(parts, textPart(asString(row["thinking"]), true))
		case "redacted_thinking":
			// The upstream signature is opaque and cannot be interpreted as a Gemini signature.
		case "tool_use":
			part, err := makeCall(asString(row["id"]), asString(row["name"]), asObject(row["input"]))
			if err != nil {
				return nil, err
			}
			parts = append(parts, part)
		default:
			return nil, unsupported("response content")
		}
	}
	return parts, nil
}

type usageEvidence struct {
	input, output, total, cache, cacheWrite, thoughts *int64
}

func intEvidence(value any) (*int64, error) {
	if value == nil {
		return nil, nil
	}
	n, ok := value.(json.Number)
	if !ok {
		return nil, ErrMalformed
	}
	i, err := n.Int64()
	if err != nil || i < 0 || i > maxEvidenceTokens {
		return nil, ErrMalformed
	}
	return &i, nil
}

func (e *usageEvidence) update(data object, protocol string) error {
	input, output := "input_tokens", "output_tokens"
	inputDetails, outputDetails := input+"_details", output+"_details"
	if protocol == ChatCompletions {
		input, output = "prompt_tokens", "completion_tokens"
		inputDetails, outputDetails = input+"_details", output+"_details"
	}
	for _, source := range []struct {
		value any
		dst   **int64
	}{
		{data[input], &e.input},
		{data[output], &e.output},
		{data["total_tokens"], &e.total},
		{data["cache_read_input_tokens"], &e.cache},
		{data["cache_creation_input_tokens"], &e.cacheWrite},
		{asObject(data[inputDetails])["cached_tokens"], &e.cache},
		{asObject(data[outputDetails])["reasoning_tokens"], &e.thoughts},
	} {
		token, err := intEvidence(source.value)
		if err != nil {
			return err
		}
		if token != nil {
			*source.dst = token
		}
	}
	if e.output != nil && e.thoughts != nil && *e.thoughts > *e.output {
		return ErrMalformed
	}
	if protocol == Messages && e.input != nil {
		if *e.input+at(e.cache)+at(e.cacheWrite) > maxEvidenceTokens {
			return ErrMalformed
		}
	}
	return nil
}

func at(value *int64) int64 {
	if value == nil {
		return 0
	}
	return *value
}

func (e usageEvidence) fields(protocol string) object {
	out := object{}
	if e.input != nil {
		input := *e.input
		if protocol == Messages {
			input += at(e.cache) + at(e.cacheWrite)
		}
		out["promptTokenCount"] = input
	}
	if e.output != nil {
		out["candidatesTokenCount"] = *e.output - at(e.thoughts)
	}
	if e.cache != nil {
		out["cachedContentTokenCount"] = *e.cache
	}
	if e.thoughts != nil {
		out["thoughtsTokenCount"] = *e.thoughts
	}
	if e.total != nil {
		out["totalTokenCount"] = *e.total
	} else if input, ok := out["promptTokenCount"].(int64); ok && e.output != nil {
		out["totalTokenCount"] = input + *e.output
	}
	return out
}
