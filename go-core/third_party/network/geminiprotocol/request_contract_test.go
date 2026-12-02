package geminiprotocol

import (
	"errors"
	"strings"
	"testing"
)

func TestPrepareRequestPreservesInlineImageAndToolPair(t *testing.T) {
	const body = `{"model":"models/public","systemInstruction":{"role":"system","parts":[{"text":"Use the photo"},{"text":"Describe the scene"}]},
	"contents":[{"parts":[{"text":"Where is this?"},{"inlineData":{"mimeType":"image/png","data":"iVBORw0KGgo="}}]},
	{"role":"model","parts":[{"text":"Hidden draft","thought":true,"thoughtSignature":"opaque"},
	{"text":"Checking the forecast"},{"functionCall":{"name":"forecast","args":{"city":"Denver"}}}]},
	{"parts":[{"functionResponse":{"name":"forecast","response":{"temp":15}}}]}]}`
	tests := []struct {
		protocol string
		want     []string
	}{
		{ChatCompletions, []string{`"role":"system"`, `"url":"data:image/png;base64,iVBORw0KGgo="`, `"tool_call_id":"call_newnoa_1_2"`}},
		{Responses, []string{`"type":"input_image"`, `"image_url":"data:image/png;base64,iVBORw0KGgo="`, `"annotations":[]`, `"type":"function_call_output"`, `"call_id":"call_newnoa_1_2"`}},
		{Messages, []string{`"media_type":"image/png"`, `"type":"base64"`, `"data":"iVBORw0KGgo="`, `"tool_use_id":"call_newnoa_1_2"`}},
	}
	for _, tt := range tests {
		t.Run(tt.protocol, func(t *testing.T) {
			raw, err := PrepareRequest([]byte(body), tt.protocol, "public", "upstream", true)
			if err != nil {
				t.Fatal(err)
			}
			got := string(raw)
			for _, want := range append(tt.want, `Use the photo\nDescribe the scene`, `Checking the forecast`, `"model":"upstream"`) {
				if !strings.Contains(got, want) {
					t.Errorf("missing %q in %s", want, got)
				}
			}
			if strings.Contains(got, "Hidden draft") || strings.Contains(got, "opaque") || strings.Contains(got, "models/public") {
				t.Fatalf("untranslatable metadata present: %s", got)
			}
		})
	}
}

func TestPrepareRequestRejectsUnsupportedConversationShapes(t *testing.T) {
	tests := []struct {
		name, body string
		want       error
	}{
		{"additional document", `{} {}`, ErrMalformed},
		{"unknown request field", `{"unknown":true}`, ErrUnsupported},
		{"system type", `{"systemInstruction":[]}`, ErrMalformed},
		{"system role", `{"systemInstruction":{"role":"assistant"}}`, ErrMalformed},
		{"unknown system field", `{"systemInstruction":{"extra":true}}`, ErrUnsupported},
		{"empty system text", `{"systemInstruction":{"parts":[]}}`, ErrMalformed},
		{"unsupported system part", `{"systemInstruction":{"parts":[{"text":true}]}}`, ErrUnsupported},
		{"no turns", `{"contents":[]}`, ErrMalformed},
		{"unknown role", `{"contents":[{"role":"assistant","parts":[{"text":"hi"}]}]}`, ErrMalformed},
		{"unknown content field", `{"contents":[{"extra":true,"parts":[{"text":"hi"}]}]}`, ErrUnsupported},
		{"missing parts", `{"contents":[{}]}`, ErrMalformed},
		{"empty part", `{"contents":[{"parts":[{}]}]}`, ErrMalformed},
		{"invalid text", `{"contents":[{"parts":[{"text":3}]}]}`, ErrMalformed},
		{"multiple kinds", `{"contents":[{"parts":[{"text":"hi","inlineData":{"mimeType":"image/png","data":"iVBORw0KGgo="}}]}]}`, ErrMalformed},
		{"unsupported inline type", `{"contents":[{"parts":[{"inlineData":{"mimeType":"application/pdf","data":"YWJj"}}]}]}`, ErrUnsupported},
		{"invalid base64", `{"contents":[{"parts":[{"inlineData":{"mimeType":"image/png","data":"a"}}]}]}`, ErrMalformed},
		{"missing thought text", `{"contents":[{"role":"model","parts":[{"thought":true}]}]}`, ErrMalformed},
		{"only thought text", `{"contents":[{"role":"model","parts":[{"text":"internal","thought":true}]}]}`, ErrMalformed},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			raw, err := PrepareRequest([]byte(tt.body), ChatCompletions, "public", "upstream", false)
			if !errors.Is(err, tt.want) || raw != nil {
				t.Fatalf("got %s and %v, want %v", raw, err, tt.want)
			}
		})
	}
}
