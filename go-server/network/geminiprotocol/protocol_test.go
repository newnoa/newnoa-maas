package geminiprotocol

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

const geminiToolTurn = `{
  "systemInstruction":{"role":"user","parts":[{"text":"Use tools"}]},
  "contents":[
    {"role":"user","parts":[{"text":"Hello"}]},
    {"role":"model","parts":[{"functionCall":{"id":"call-1","name":"lookup","args":{"city":"Denver"}}}]},
    {"role":"user","parts":[{"functionResponse":{"name":"lookup","id":"call-1","response":{"temp":1}}}]}
  ],
  "tools":[{"functionDeclarations":[{"name":"lookup","parametersJsonSchema":{"type":"object"}}]}],
  "generationConfig":{"maxOutputTokens":65536,"thinkingConfig":{"includeThoughts":true,"thinkingBudget":-1}}
}`

func TestPrepareRequestKeepsToolIdentity(t *testing.T) {
	for _, protocol := range []string{ChatCompletions, Responses, Messages} {
		t.Run(protocol, func(t *testing.T) {
			raw, err := PrepareRequest([]byte(geminiToolTurn), protocol, "public", "upstream", true)
			if err != nil {
				t.Fatal(err)
			}
			root := testObject(t, raw)
			if root["model"] != "upstream" || root["stream"] != true || len(root["tools"].([]any)) != 1 {
				t.Fatalf("unexpected request %s", raw)
			}
			switch protocol {
			case ChatCompletions:
				rows := root["messages"].([]any)
				call := rows[2].(map[string]any)["tool_calls"].([]any)[0].(map[string]any)
				result := rows[3].(map[string]any)
				if call["id"] != "call-1" || result["tool_call_id"] != "call-1" || result["content"] != `{"temp":1}` {
					t.Fatalf("tool identity lost: %s", raw)
				}
			case Responses:
				rows := root["input"].([]any)
				if rows[1].(map[string]any)["call_id"] != "call-1" || rows[2].(map[string]any)["call_id"] != "call-1" {
					t.Fatalf("tool identity lost: %s", raw)
				}
			case Messages:
				rows := root["messages"].([]any)
				result := rows[2].(map[string]any)["content"].([]any)[0].(map[string]any)
				if result["tool_use_id"] != "call-1" || root["max_tokens"] != float64(65536) {
					t.Fatalf("tool result lost: %s", raw)
				}
			}
		})
	}
}

func TestPrepareRequestMapsAgyModelRoleToolResult(t *testing.T) {
	raw := strings.Replace(geminiToolTurn, `{"role":"user","parts":[{"functionResponse"`, `{"role":"model","parts":[{"functionResponse"`, 1)
	for _, protocol := range []string{ChatCompletions, Responses, Messages} {
		out, err := PrepareRequest([]byte(raw), protocol, "public", "upstream", true)
		if err != nil {
			t.Fatalf("%s rejected agy function response: %v", protocol, err)
		}
		if protocol == Messages {
			rows := testObject(t, out)["messages"].([]any)
			if asObject(rows[len(rows)-1])["role"] != "user" {
				t.Fatalf("Sent Anthropic tool_result as wrong role: %s", out)
			}
		}
	}
}

func TestTranslateResponseReportsOnlyActualUsage(t *testing.T) {
	const raw = `{"choices":[{"index":0,"message":{"content":"Hello","tool_calls":[{"id":"one","type":"function","function":{"name":"lookup","arguments":"{}"}}]},"finish_reason":"tool_calls"}],"usage":{"prompt_tokens":11,"completion_tokens":7,"total_tokens":18,"prompt_tokens_details":{"cached_tokens":0},"completion_tokens_details":{"reasoning_tokens":4}}}`
	out, err := TranslateResponse([]byte(raw), ChatCompletions, "public")
	if err != nil {
		t.Fatal(err)
	}
	root := testObject(t, out)
	candidate := root["candidates"].([]any)[0].(map[string]any)
	usage := root["usageMetadata"].(map[string]any)
	if root["modelVersion"] != "public" || candidate["finishReason"] != "STOP" || usage["promptTokenCount"] != float64(11) || usage["candidatesTokenCount"] != float64(3) || usage["thoughtsTokenCount"] != float64(4) || usage["cachedContentTokenCount"] != float64(0) {
		t.Fatalf("incorrect response: %s", out)
	}
}

func TestStreamBuffersToolFragmentsAndPreservesTerminalUsage(t *testing.T) {
	s, err := NewStream(ChatCompletions, "example")
	if err != nil {
		t.Fatal(err)
	}
	for _, raw := range []string{
		`{"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"call-1","type":"function","function":{"name":"lookup","arguments":"{\"a\":"}},{"index":1,"id":"call-2","type":"function","function":{"name":"other","arguments":"{"}}]},"finish_reason":null}]}`,
		`{"choices":[{"index":0,"delta":{"tool_calls":[{"index":1,"function":{"arguments":"}"}},{"index":0,"function":{"arguments":"1}"}}]},"finish_reason":null}]}`,
	} {
		events, err := s.Translate("", []byte(raw))
		if err != nil || len(events) != 0 || s.Complete() {
			t.Fatalf("premature tool emission: %s %v", events, err)
		}
	}
	events, err := s.Translate("", []byte(`{"choices":[{"index":0,"delta":{},"finish_reason":"tool_calls"}]}`))
	if err != nil || len(events) != 1 {
		t.Fatalf("terminal event %s %v", events, err)
	}
	result := testObject(t, events[0])
	parts := result["candidates"].([]any)[0].(map[string]any)["content"].(map[string]any)["parts"].([]any)
	if len(parts) != 2 || parts[0].(map[string]any)["functionCall"].(map[string]any)["id"] != "call-1" || parts[1].(map[string]any)["functionCall"].(map[string]any)["id"] != "call-2" {
		t.Fatalf("tool order or identity lost: %s", events)
	}
	usage, err := s.Translate("", []byte(`{"choices":[],"usage":{"prompt_tokens":12}}`))
	if err != nil || len(usage) != 1 || s.Complete() {
		t.Fatalf("invalid reported usage: %s %v", usage, err)
	}
	fields := testObject(t, usage[0])["usageMetadata"].(map[string]any)
	if len(fields) != 1 || fields["promptTokenCount"] != float64(12) {
		t.Fatalf("invented usage: %s", usage)
	}
	if _, err = s.Translate("", []byte("[DONE]")); err != nil || !s.Complete() {
		t.Fatalf("completion not established: %v", err)
	}
}

func testObject(t *testing.T, raw []byte) map[string]any {
	t.Helper()
	var root map[string]any
	if err := json.Unmarshal(raw, &root); err != nil {
		t.Fatalf("invalid JSON %s: %v", raw, err)
	}
	return root
}

func TestPrepareRequestRejectsUnsupportedCapabilityBeforeDispatch(t *testing.T) {
	for _, raw := range []string{
		`{"contents":[{"parts":[{"fileData":{"fileUri":"http://127.0.0.1/private"}}]}]}`,
		`{"contents":[{"parts":[{"text":"hi"}]}],"tools":[{"codeExecution":{}}]}`,
		`{"contents":[{"parts":[{"text":"hi"}]}],"generationConfig":{"responseModalities":["IMAGE"]}}`,
	} {
		if _, err := PrepareRequest([]byte(raw), ChatCompletions, "public", "upstream", true); !errors.Is(err, ErrUnsupported) {
			t.Errorf("unsupported feature returned %v", err)
		}
	}
	for _, raw := range []string{
		`{"model":"other","contents":[{"parts":[{"text":"hi"}]}]}`,
		strings.Replace(geminiToolTurn, `"id":"call-1","response"`, `"id":"call-2","response"`, 1),
	} {
		if _, err := PrepareRequest([]byte(raw), ChatCompletions, "public", "upstream", true); !errors.Is(err, ErrMalformed) {
			t.Errorf("malformed request returned %v", err)
		}
	}
}

func TestResponsesToolAndTerminalEvents(t *testing.T) {
	s, err := NewStream(Responses, "public")
	if err != nil {
		t.Fatal(err)
	}
	for i, raw := range []string{
		`{"type":"response.created","response":{"status":"in_progress"}}`,
		`{"type":"response.output_item.added","output_index":0,"item":{"type":"function_call","call_id":"call-1","name":"lookup","arguments":""}}`,
		`{"type":"response.function_call_arguments.delta","output_index":0,"delta":"{\"a\":"}`,
		`{"type":"response.function_call_arguments.delta","output_index":0,"delta":"1}"}`,
		`{"type":"response.function_call_arguments.done","output_index":0,"arguments":"{\"a\":1}"}`,
		`{"type":"response.output_item.done","output_index":0,"item":{"type":"function_call","call_id":"call-1","name":"lookup","arguments":"{\"a\":1}"}}`,
		`{"type":"response.completed","response":{"status":"completed","usage":{"input_tokens":3,"output_tokens":7,"output_tokens_details":{"reasoning_tokens":4}}}}`,
	} {
		out, err := s.Translate("", []byte(raw))
		if err != nil {
			t.Fatalf("event %d: %v", i, err)
		}
		switch i {
		case 5:
			if len(out) != 1 || !strings.Contains(string(out[0]), `"functionCall":{"args":{"a":1},"id":"call-1"`) {
				t.Fatalf("expected completed tool call, got %s", out)
			}
		case 6:
			if len(out) != 1 || !strings.Contains(string(out[0]), `"candidatesTokenCount":3`) || !s.Complete() {
				t.Fatalf("expected completed usage, got %s", out)
			}
		default:
			if len(out) != 0 || s.Complete() {
				t.Fatalf("premature output %s", out)
			}
		}
	}
}

func TestMessagesToolAndCacheEvents(t *testing.T) {
	s, err := NewStream(Messages, "public")
	if err != nil {
		t.Fatal(err)
	}
	for i, raw := range []string{
		`{"type":"message_start","message":{"usage":{"input_tokens":6,"cache_read_input_tokens":13,"cache_creation_input_tokens":2}}}`,
		`{"type":"content_block_start","index":0,"content_block":{"type":"tool_use","id":"toolu_test","name":"lookup","input":{}}}`,
		`{"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":"{\"city\":"}}`,
		`{"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":"\"Denver\"}"}}`,
		`{"type":"content_block_stop","index":0}`,
		`{"type":"message_delta","delta":{"stop_reason":"tool_use"},"usage":{"output_tokens":4}}`,
		`{"type":"message_stop"}`,
	} {
		out, err := s.Translate("", []byte(raw))
		if err != nil {
			t.Fatalf("event %d: %v", i, err)
		}
		var want string
		switch i {
		case 0:
			want = `"promptTokenCount":21`
		case 4:
			want = `"functionCall":{"args":{"city":"Denver"},"id":"toolu_test"`
		case 5:
			want = `"totalTokenCount":25`
		}
		if want != "" && (len(out) != 1 || !strings.Contains(string(out[0]), want)) || want == "" && len(out) != 0 {
			t.Fatalf("event %d: unexpected output %s", i, out)
		}
		if s.Complete() != (i == 6) {
			t.Fatalf("event %d: unexpected terminal state", i)
		}
	}
}
