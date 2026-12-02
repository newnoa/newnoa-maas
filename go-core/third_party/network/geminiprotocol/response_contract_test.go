package geminiprotocol

import (
	"errors"
	"reflect"
	"strings"
	"testing"
)

func TestCompleteResponseProtocolContract(t *testing.T) {
	tests := []struct {
		name, protocol, response, expected string
	}{
		{
			"chat candidates and legacy call", ChatCompletions,
			`{"choices":[{"index":0,"finish_reason":"function_call","message":{"content":"Looking up","reasoning_content":"Need current weather","function_call":{"name":"forecast","arguments":"{}"}}},
			{"index":1,"finish_reason":"content_filter","message":{"refusal":"Unavailable"}}],"usage":{"prompt_tokens":10,"completion_tokens":7,"total_tokens":17,"prompt_tokens_details":{"cached_tokens":2},"completion_tokens_details":{"reasoning_tokens":3}}}`,
			`{"modelVersion":"public","candidates":[{"index":0,"finishReason":"STOP","content":{"role":"model","parts":[{"text":"Need current weather","thought":true},{"text":"Looking up"},{"functionCall":{"id":"call_newnoa_legacy_0","name":"forecast","args":{}}}]}},
			{"index":1,"finishReason":"SAFETY","content":{"role":"model","parts":[{"text":"Unavailable"}]}}],
			"usageMetadata":{"promptTokenCount":10,"candidatesTokenCount":4,"thoughtsTokenCount":3,"cachedContentTokenCount":2,"totalTokenCount":17}}`,
		},
		{
			"responses with tool and reasoning", Responses,
			`{"status":"completed","output":[{"type":"reasoning","summary":[{"type":"summary_text","text":"Need the forecast"}]},
			{"type":"function_call","name":"forecast","call_id":"call-1","arguments":"{\"city\":\"Denver\"}"},{"type":"message","content":[{"type":"output_text","text":"Checking"}]}]}`,
			`{"modelVersion":"public","candidates":[{"index":0,"finishReason":"STOP","content":{"role":"model",
			"parts":[{"text":"Need the forecast","thought":true},{"functionCall":{"id":"call-1","name":"forecast","args":{"city":"Denver"}}},{"text":"Checking"}]}}]}`,
		},
		{
			"responses refusal", Responses,
			`{"status":"completed","output":[{"type":"message","content":[{"type":"refusal","refusal":"Unavailable"}]}]}`,
			`{"modelVersion":"public","candidates":[{"index":0,"finishReason":"SAFETY","content":{"role":"model","parts":[{"text":"Unavailable"}]}}]}`,
		},
		{
			"responses token limit", Responses,
			`{"status":"incomplete","incomplete_details":{"reason":"max_output_tokens"}}`,
			`{"modelVersion":"public","candidates":[{"index":0,"finishReason":"MAX_TOKENS"}]}`,
		},
		{
			"messages cache and thoughts", Messages,
			`{"stop_reason":"pause_turn","content":[{"type":"redacted_thinking","data":"opaque"},{"type":"thinking","thinking":"Need weather","signature":"opaque"},
			{"type":"tool_use","name":"forecast","id":"tool-1","input":{"city":"Denver"}},{"type":"text","text":"Checking"}],
			"usage":{"input_tokens":5,"cache_creation_input_tokens":2,"cache_read_input_tokens":8,"output_tokens":4}}`,
			`{"modelVersion":"public","candidates":[{"index":0,"finishReason":"OTHER","content":{"role":"model",
			"parts":[{"text":"Need weather","thought":true},{"functionCall":{"id":"tool-1","name":"forecast","args":{"city":"Denver"}}},{"text":"Checking"}]}}],
			"usageMetadata":{"promptTokenCount":15,"candidatesTokenCount":4,"cachedContentTokenCount":8,"totalTokenCount":19}}`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			raw, err := TranslateResponse([]byte(tt.response), tt.protocol, "public")
			if err != nil {
				t.Fatal(err)
			}
			if want := testObject(t, []byte(tt.expected)); !reflect.DeepEqual(testObject(t, raw), want) {
				t.Fatalf("got %s, want %s", raw, tt.expected)
			}
		})
	}
}

func TestCompleteResponseRejectsInvalidProviderData(t *testing.T) {
	tests := []struct {
		name, protocol, response string
		want                     error
	}{
		{"unknown protocol", "/unknown", `{}`, ErrUnsupported},
		{"error envelope", ChatCompletions, `{"error":{"message":"Unavailable"}}`, ErrMalformed},
		{"missing candidate", ChatCompletions, `{"choices":[]}`, ErrMalformed},
		{"invalid index", ChatCompletions, `{"choices":[{"index":8}]}`, ErrMalformed},
		{"repeated index", ChatCompletions, `{"choices":[{"index":0,"finish_reason":"stop","message":{}},{"index":0}]}`, ErrMalformed},
		{"unknown stop reason", ChatCompletions, `{"choices":[{"index":0,"finish_reason":"unknown"}]}`, ErrMalformed},
		{"missing message", ChatCompletions, `{"choices":[{"index":0,"finish_reason":"stop"}]}`, ErrMalformed},
		{"unknown tool type", ChatCompletions, `{"choices":[{"index":0,"finish_reason":"tool_calls","message":{"tool_calls":[{"type":"unknown"}]}}]}`, ErrMalformed},
		{"invalid legacy call", ChatCompletions, `{"choices":[{"index":0,"finish_reason":"function_call","message":{"function_call":{"name":"forecast","arguments":"["}}}]}`, ErrMalformed},
		{"pending response", Responses, `{"status":"in_progress"}`, ErrMalformed},
		{"unknown response item", Responses, `{"status":"completed","output":[{"type":"unknown"}]}`, ErrUnsupported},
		{"unknown response content", Responses, `{"status":"completed","output":[{"type":"message","content":[{"type":"unknown"}]}]}`, ErrUnsupported},
		{"invalid response tool input", Responses, `{"status":"completed","output":[{"type":"function_call","name":"forecast","call_id":"call-1","arguments":"[]"}]}`, ErrMalformed},
		{"unknown messages content", Messages, `{"stop_reason":"stop_sequence","content":[{"type":"unknown"}]}`, ErrUnsupported},
		{"empty messages tool input", Messages, `{"stop_reason":"tool_use","content":[{"type":"tool_use","id":"tool-1","name":"forecast"}]}`, ErrMalformed},
		{"non-numeric usage", Responses, `{"status":"completed","usage":{"input_tokens":"8"}}`, ErrMalformed},
		{"fractional usage", Responses, `{"status":"completed","usage":{"input_tokens":1.5}}`, ErrMalformed},
		{"inconsistent reasoning", Responses, `{"status":"completed","usage":{"output_tokens":1,"output_tokens_details":{"reasoning_tokens":2}}}`, ErrMalformed},
		{"out of range total input", Messages, `{"stop_reason":"end_turn","usage":{"input_tokens":1000000000,"cache_read_input_tokens":1}}`, ErrMalformed},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			raw, err := TranslateResponse([]byte(tt.response), tt.protocol, "public")
			if !errors.Is(err, tt.want) || raw != nil {
				t.Fatalf("got %s and %v, want %v", raw, err, tt.want)
			}
		})
	}
}

func TestStreamPreservesTextAndTerminalState(t *testing.T) {
	tests := []struct {
		name, protocol string
		frames         []struct{ event, data, want string }
	}{
		{"chat", ChatCompletions, []struct{ event, data, want string }{
			{"", " ", ""},
			{"", `{"choices":[{"index":0,"delta":{"reasoning_content":"Plan","content":"Answer"}}]}`, `"parts":[{"text":"Plan","thought":true},{"text":"Answer"}]`},
			{"", `{"choices":[{"index":0,"delta":{"function_call":{"name":"forecast","arguments":"{}"}},"finish_reason":"function_call"}]}`, `"id":"call_newnoa_legacy_0"`},
			{"", "[DONE]", ""},
		}},
		{"responses", Responses, []struct{ event, data, want string }{
			{"response.output_item.added", `{"item":{"type":"message"}}`, ""},
			{"response.reasoning_summary_text.delta", `{"delta":"Plan"}`, `{"text":"Plan","thought":true}`},
			{"response.output_text.delta", `{"delta":"Answer"}`, `{"text":"Answer"}`},
			{"response.incomplete", `{"response":{"status":"incomplete","incomplete_details":{"reason":"max_output_tokens"}}}`, `"finishReason":"MAX_TOKENS"`},
		}},
		{"messages", Messages, []struct{ event, data, want string }{
			{"ping", `{}`, ""},
			{"message_start", `{"message":{"usage":{"input_tokens":3}}}`, `"promptTokenCount":3`},
			{"content_block_start", `{"index":0,"content_block":{"type":"thinking","thinking":"Plan"}}`, `{"text":"Plan","thought":true}`},
			{"content_block_delta", `{"index":0,"delta":{"type":"signature_delta","signature":"opaque"}}`, ""},
			{"content_block_stop", `{"index":0}`, ""},
			{"content_block_start", `{"index":1,"content_block":{"type":"text","text":""}}`, ""},
			{"content_block_delta", `{"index":1,"delta":{"type":"text_delta","text":"Answer"}}`, `{"text":"Answer"}`},
			{"content_block_stop", `{"index":1}`, ""},
			{"content_block_start", `{"index":2,"content_block":{"type":"tool_use","id":"tool-2","name":"forecast","input":{"city":"Denver"}}}`, ""},
			{"content_block_stop", `{"index":2}`, `"args":{"city":"Denver"}`},
			{"message_delta", `{"delta":{"stop_reason":"tool_use"},"usage":{"output_tokens":5}}`, `"totalTokenCount":8`},
			{"message_stop", `{}`, ""},
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			stream, err := NewStream(tt.protocol, "public")
			if err != nil {
				t.Fatal(err)
			}
			for i, frame := range tt.frames {
				data, err := stream.Translate(frame.event, []byte(frame.data))
				if err != nil {
					t.Fatalf("frame %d: %v", i, err)
				}
				if frame.want == "" && len(data) != 0 || frame.want != "" &&
					(len(data) != 1 || !strings.Contains(string(data[0]), frame.want)) {
					t.Fatalf("frame %d: got %s, want %q", i, data, frame.want)
				}
				if stream.Complete() != (i == len(tt.frames)-1) {
					t.Fatalf("frame %d: unexpected completion", i)
				}
			}
		})
	}
}

func TestStreamRejectsTruncatedOrInvalidProviderSequences(t *testing.T) {
	tests := []struct {
		name, protocol string
		start          string
		event, data    string
		want           error
	}{
		{"unexpected done", ChatCompletions, "", "", "[DONE]", ErrMalformed},
		{"unfinished candidate", ChatCompletions, `{"choices":[{"index":0,"finish_reason":"stop"},{"index":1,"delta":{"content":"hi"}}]}`, "", "[DONE]", ErrMalformed},
		{"wrong delta type", Responses, "", "response.output_text.delta", `{"delta":1}`, ErrMalformed},
		{"wrong event type", Responses, "", "response.completed", `{"type":"response.in_progress"}`, ErrMalformed},
		{"unknown event type", Responses, "", "response.unknown", `{}`, ErrUnsupported},
		{"premature stop", Messages, `{"type":"message_start"}`, "message_stop", `{}`, ErrMalformed},
		{"block before start", Messages, "", "content_block_start", `{"index":0,"content_block":{"type":"text"}}`, ErrMalformed},
		{"unopened block", Messages, `{"type":"message_start"}`, "content_block_stop", `{"index":0}`, ErrMalformed},
		{"error event", Messages, "", "error", `{"error":"Unavailable"}`, ErrMalformed},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			stream, err := NewStream(tt.protocol, "public")
			if err != nil {
				t.Fatal(err)
			}
			if tt.start != "" {
				if _, err := stream.Translate("", []byte(tt.start)); err != nil {
					t.Fatal(err)
				}
			}
			if data, err := stream.Translate(tt.event, []byte(tt.data)); !errors.Is(err, tt.want) || len(data) != 0 || stream.Complete() {
				t.Fatalf("invalid sequence produced %s, %v, complete=%t", data, err, stream.Complete())
			}
		})
	}
}
