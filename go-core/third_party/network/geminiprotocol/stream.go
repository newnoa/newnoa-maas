package geminiprotocol

import (
	"bytes"
	"sort"
	"strings"
)

const (
	maxToolArguments       = 1 << 20
	maxStreamToolArguments = 8 << 20
)

type toolFragment struct {
	id, name, kind string
	arguments      strings.Builder
	streamBytes    *int
}

func (p *toolFragment) appendArgs(delta string) error {
	if p.arguments.Len()+len(delta) > maxToolArguments || *p.streamBytes+len(delta) > maxStreamToolArguments {
		return ErrMalformed
	}
	*p.streamBytes += len(delta)
	p.arguments.WriteString(delta)
	return nil
}

func (p *toolFragment) call() (object, error) {
	return rawCall(p.id, p.name, p.arguments.String())
}

type chatChoice struct {
	tools       map[int]*toolFragment
	streamBytes *int
	finish      bool
}

// Stream translates each upstream SSE event independently while keeping incomplete tool arguments
// private until their full JSON object arrives.
type Stream struct {
	protocol, model  string
	started, stopped bool
	finish           bool
	failure          bool
	usage            usageEvidence
	toolBytes        int
	choices          map[int]*chatChoice
	blocks           map[int]*toolFragment
	responsesToolIDs map[int]string
}

// NewStream creates a translator for one upstream generation response.
func NewStream(upstreamProtocol, publicModel string) (*Stream, error) {
	if !supportedProtocol(upstreamProtocol) {
		return nil, unsupported("upstream protocol")
	}
	return &Stream{
		protocol: upstreamProtocol, model: publicModel,
		choices: make(map[int]*chatChoice), blocks: make(map[int]*toolFragment),
		responsesToolIDs: make(map[int]string),
	}, nil
}

// Complete reports whether a valid upstream terminal event was observed.
func (s *Stream) Complete() bool { return s.stopped && !s.failure }

// Translate takes the SSE event name and the decoded data field, without an SSE envelope. Each
// returned JSON document is the data field of a Gemini SSE event. A nil result emits nothing.
func (s *Stream) Translate(event string, data []byte) (result [][]byte, err error) {
	defer func() {
		if err != nil {
			s.failure = true
		}
	}()
	if s.failure {
		return nil, ErrMalformed
	}
	data = bytes.TrimSpace(data)
	if len(data) == 0 {
		return nil, nil
	}
	if s.stopped {
		return nil, ErrMalformed
	}
	if s.protocol == ChatCompletions && bytes.Equal(data, []byte("[DONE]")) {
		if !s.finish {
			return nil, ErrMalformed
		}
		for _, choice := range s.choices {
			if !choice.finish {
				return nil, ErrMalformed
			}
		}
		s.stopped = true
		return nil, nil
	}
	if event == "error" {
		return nil, ErrMalformed
	}
	payload, err := decode(data)
	if err != nil || payload["error"] != nil {
		return nil, ErrMalformed
	}
	kind := asString(payload["type"])
	if kind != "" && event != "" && event != kind && s.protocol != ChatCompletions {
		return nil, ErrMalformed
	}
	if kind == "" {
		kind = event
	}
	var candidates []any
	reportUsage := false
	switch s.protocol {
	case ChatCompletions:
		candidates, reportUsage, err = s.chatDelta(payload)
	case Responses:
		candidates, reportUsage, err = s.responsesDelta(kind, payload)
	case Messages:
		candidates, reportUsage, err = s.messagesDelta(kind, payload)
	}
	if err != nil {
		return nil, err
	}
	var usage object
	if reportUsage {
		usage = s.usage.fields(s.protocol)
	}
	if len(candidates) == 0 && len(usage) == 0 {
		return nil, nil
	}
	frame, err := resultJSON(s.model, candidates, usage)
	if err != nil {
		return nil, err
	}
	return [][]byte{frame}, nil
}

func (s *Stream) chatDelta(payload object) ([]any, bool, error) {
	usage := asObject(payload["usage"])
	if err := s.usage.update(usage, s.protocol); err != nil {
		return nil, false, err
	}
	rows, ok := payload["choices"].([]any)
	if !ok || len(rows) > 8 {
		return nil, false, ErrMalformed
	}
	candidates := []any{}
	inFrame := map[int]bool{}
	for _, row := range rows {
		value := asObject(row)
		idx, ok := nonnegativeIndex(value["index"], 7)
		if !ok || inFrame[idx] {
			return nil, false, ErrMalformed
		}
		inFrame[idx] = true
		choice := s.choices[idx]
		if choice == nil {
			choice = &chatChoice{tools: make(map[int]*toolFragment), streamBytes: &s.toolBytes}
			s.choices[idx] = choice
		}
		if choice.finish {
			return nil, false, ErrMalformed
		}
		delta := asObject(value["delta"])
		parts := []any{}
		if thought := asString(delta["reasoning_content"]); thought != "" {
			parts = append(parts, textPart(thought, true))
		}
		for _, field := range []string{"content", "refusal"} {
			if text := asString(delta[field]); text != "" {
				parts = append(parts, textPart(text, false))
			}
		}
		for _, item := range asArray(delta["tool_calls"]) {
			call := asObject(item)
			i, ok := nonnegativeIndex(call["index"], 255)
			if !ok {
				return nil, false, ErrMalformed
			}
			if err := choice.applyTool(i, asString(call["id"]), asObject(call["function"])); err != nil {
				return nil, false, err
			}
		}
		if fn := asObject(delta["function_call"]); fn != nil {
			if err := choice.applyTool(0, "call_newnoa_legacy_0", fn); err != nil {
				return nil, false, err
			}
		}
		finish := ""
		if reason := asString(value["finish_reason"]); reason != "" {
			var err error
			finish, err = failReason(reason)
			if err != nil {
				return nil, false, err
			}
			choice.finish, s.finish = true, true
			if reason == "tool_calls" || reason == "function_call" || reason == "stop" {
				indexes := make([]int, 0, len(choice.tools))
				for i := range choice.tools {
					indexes = append(indexes, i)
				}
				sort.Ints(indexes)
				for _, i := range indexes {
					part, err := choice.tools[i].call()
					if err != nil {
						return nil, false, err
					}
					parts = append(parts, part)
				}
			}
			clear(choice.tools)
		}
		if len(parts) > 0 || finish != "" {
			candidates = append(candidates, candidate(idx, parts, finish))
		}
	}
	return candidates, usage != nil, nil
}

func (c *chatChoice) applyTool(idx int, id string, fn object) error {
	block := c.tools[idx]
	if block == nil {
		block = &toolFragment{streamBytes: c.streamBytes}
		c.tools[idx] = block
	}
	if id != "" {
		if block.id != "" && block.id != id {
			return ErrMalformed
		}
		block.id = id
	}
	if name := asString(fn["name"]); name != "" {
		if block.name != "" && block.name != name {
			return ErrMalformed
		}
		block.name = name
	}
	return block.appendArgs(asString(fn["arguments"]))
}

func (s *Stream) responsesDelta(kind string, data object) ([]any, bool, error) {
	switch kind {
	case "response.created", "response.in_progress", "response.content_part.added", "response.content_part.done",
		"response.reasoning_summary_part.added", "response.reasoning_summary_part.done", "response.reasoning_summary_text.done",
		"response.output_text.done", "response.refusal.done", "response.output_text.annotation.added", "ping":
		return nil, false, nil
	case "response.output_text.delta", "response.refusal.delta", "response.reasoning_summary_text.delta", "response.reasoning_text.delta":
		text, ok := data["delta"].(string)
		if !ok {
			return nil, false, ErrMalformed
		}
		return []any{candidate(0, []any{textPart(text, strings.HasPrefix(kind, "response.reasoning"))}, "")}, false, nil
	case "response.output_item.added", "response.output_item.done":
		return s.responsesItem(kind, data)
	case "response.function_call_arguments.delta", "response.function_call_arguments.done":
		index, ok := nonnegativeIndex(data["output_index"], 255)
		block := s.blocks[index]
		if !ok || block == nil || block.kind != "function_call" {
			return nil, false, ErrMalformed
		}
		if kind == "response.function_call_arguments.delta" {
			delta, ok := data["delta"].(string)
			if !ok {
				return nil, false, ErrMalformed
			}
			return nil, false, block.appendArgs(delta)
		}
		args, ok := data["arguments"].(string)
		if !ok || args != block.arguments.String() && (block.arguments.Len() != 0 || block.appendArgs(args) != nil) {
			return nil, false, ErrMalformed
		}
		return nil, false, nil
	case "response.completed", "response.incomplete":
		response := asObject(data["response"])
		status := "completed"
		if kind == "response.incomplete" {
			status = "incomplete"
		}
		if response["status"] != status || len(s.blocks) > 0 && status == "completed" {
			return nil, false, ErrMalformed
		}
		finish, err := responsesFinish(response)
		if err != nil {
			return nil, false, err
		}
		usage := asObject(response["usage"])
		if err := s.usage.update(usage, s.protocol); err != nil {
			return nil, false, err
		}
		s.stopped = true
		return []any{candidate(0, nil, finish)}, usage != nil, nil
	default:
		return nil, false, unsupported("Responses stream event")
	}
}

func (s *Stream) responsesItem(kind string, data object) ([]any, bool, error) {
	item := asObject(data["item"])
	switch item["type"] {
	case "message", "reasoning":
		return nil, false, nil
	case "function_call":
	default:
		return nil, false, unsupported("Responses stream item")
	}
	index, ok := nonnegativeIndex(data["output_index"], 255)
	if !ok {
		return nil, false, ErrMalformed
	}
	id, name := asString(item["call_id"]), asString(item["name"])
	args := asString(item["arguments"])
	if kind == "response.output_item.added" {
		if id == "" || name == "" || s.blocks[index] != nil || s.responsesToolIDs[index] != "" {
			return nil, false, ErrMalformed
		}
		block := &toolFragment{kind: "function_call", id: id, name: name, streamBytes: &s.toolBytes}
		s.blocks[index] = block
		return nil, false, block.appendArgs(args)
	}
	block := s.blocks[index]
	if block == nil || block.id != id || block.name != name ||
		args != block.arguments.String() && (block.arguments.Len() != 0 || block.appendArgs(args) != nil) {
		return nil, false, ErrMalformed
	}
	delete(s.blocks, index)
	s.responsesToolIDs[index] = id
	part, err := rawCall(id, name, args)
	if err != nil {
		return nil, false, err
	}
	return []any{candidate(0, []any{part}, "")}, false, nil
}

func (s *Stream) messagesDelta(kind string, data object) ([]any, bool, error) {
	switch kind {
	case "ping":
		return nil, false, nil
	case "message_start":
		if s.started {
			return nil, false, ErrMalformed
		}
		s.started = true
		usage := asObject(asObject(data["message"])["usage"])
		return nil, usage != nil, s.usage.update(usage, s.protocol)
	case "message_delta":
		if !s.started || s.finish || len(s.blocks) > 0 {
			return nil, false, ErrMalformed
		}
		finish, err := failReason(asString(asObject(data["delta"])["stop_reason"]))
		if err != nil {
			return nil, false, err
		}
		usage := asObject(data["usage"])
		if err := s.usage.update(usage, s.protocol); err != nil {
			return nil, false, err
		}
		s.finish = true
		return []any{candidate(0, nil, finish)}, usage != nil, nil
	case "message_stop":
		if !s.finish || len(s.blocks) > 0 {
			return nil, false, ErrMalformed
		}
		s.stopped = true
		return nil, false, nil
	case "content_block_start", "content_block_delta", "content_block_stop":
		if !s.started || s.finish {
			return nil, false, ErrMalformed
		}
		return s.messagesBlock(kind, data)
	default:
		return nil, false, unsupported("Messages stream event")
	}
}

func (s *Stream) messagesBlock(kind string, data object) ([]any, bool, error) {
	index, ok := nonnegativeIndex(data["index"], 255)
	if !ok {
		return nil, false, ErrMalformed
	}
	switch kind {
	case "content_block_start":
		if s.blocks[index] != nil {
			return nil, false, ErrMalformed
		}
		item := asObject(data["content_block"])
		block := &toolFragment{kind: asString(item["type"]), id: asString(item["id"]), name: asString(item["name"]), streamBytes: &s.toolBytes}
		s.blocks[index] = block
		switch block.kind {
		case "text", "thinking":
			if text := asString(item[block.kind]); text != "" {
				return []any{candidate(0, []any{textPart(text, block.kind == "thinking")}, "")}, false, nil
			}
		case "tool_use":
			if input := asObject(item["input"]); len(input) > 0 {
				return nil, false, block.appendArgs(encodedObject(input))
			}
		case "redacted_thinking":
		default:
			return nil, false, unsupported("Messages stream content")
		}
	case "content_block_delta":
		block := s.blocks[index]
		if block == nil {
			return nil, false, ErrMalformed
		}
		delta := asObject(data["delta"])
		switch delta["type"] {
		case "text_delta", "thinking_delta":
			if block.kind != "text" && block.kind != "thinking" || delta["type"] != block.kind+"_delta" {
				return nil, false, ErrMalformed
			}
			text, ok := delta[block.kind].(string)
			if !ok {
				return nil, false, ErrMalformed
			}
			return []any{candidate(0, []any{textPart(text, block.kind == "thinking")}, "")}, false, nil
		case "input_json_delta":
			args, ok := delta["partial_json"].(string)
			if !ok || block.kind != "tool_use" {
				return nil, false, ErrMalformed
			}
			return nil, false, block.appendArgs(args)
		case "signature_delta":
			// Anthropic signing data has no Gemini equivalent.
		default:
			return nil, false, unsupported("Messages stream delta")
		}
	case "content_block_stop":
		block := s.blocks[index]
		if block == nil {
			return nil, false, ErrMalformed
		}
		delete(s.blocks, index)
		if block.kind == "tool_use" {
			if block.arguments.Len() == 0 && block.appendArgs("{}") != nil {
				return nil, false, ErrMalformed
			}
			part, err := block.call()
			if err != nil {
				return nil, false, err
			}
			return []any{candidate(0, []any{part}, "")}, false, nil
		}
	}
	return nil, false, nil
}
