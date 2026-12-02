package geminiprotocol

import (
	"errors"
	"reflect"
	"testing"
)

func TestGenerationConfigProtocolContract(t *testing.T) {
	const schema = `{"type":"OBJECT","propertyOrdering":["labels"],"properties":{"labels":{"type":"ARRAY","items":{"anyOf":[{"type":"STRING","nullable":true},{"type":"INTEGER"}]}}}}`
	const normalized = `{"type":"object","properties":{"labels":{"type":"array","items":{"anyOf":[{"type":["string","null"]},{"type":"integer"}]}}}}`
	tests := []struct {
		name, protocol, config, expected string
	}{
		{
			"chat sampling and JSON object", ChatCompletions,
			`{"temperature":1.5,"topP":0.9,"candidateCount":2,"stopSequences":["end"],
			"seed":7,"presencePenalty":-1,"frequencyPenalty":2,"responseMimeType":"application/json",
			"responseModalities":["TEXT"],"enableAffectiveDialog":false,"thinkingConfig":{"thinkingBudget":0}}`,
			`{"temperature":1.5,"top_p":0.9,"n":2,"stop":["end"],"seed":7,
			"presence_penalty":-1,"frequency_penalty":2,"reasoning_effort":"none","response_format":{"type":"json_object"}}`,
		},
		{
			"chat schema", ChatCompletions,
			`{"responseMimeType":"application/json","responseSchema":` + schema + `}`,
			`{"response_format":{"type":"json_schema","json_schema":{"name":"gemini_response","schema":` + normalized + `}}}`,
		},
		{
			"responses schema and effort", Responses,
			`{"responseMimeType":"application/json","responseJsonSchema":` + schema + `,"thinkingConfig":{"thinkingLevel":"HIGH"}}`,
			`{"text":{"format":{"type":"json_schema","name":"gemini_response","schema":` + normalized + `}},"reasoning":{"effort":"high"}}`,
		},
		{
			"messages adaptive reasoning and schema", Messages,
			`{"topK":16,"temperature":0.75,"stopSequences":["end"],"candidateCount":1,
			"thinkingConfig":{"thinkingLevel":"medium"},"responseMimeType":"application/json","responseSchema":` + schema + `}`,
			`{"top_k":16,"temperature":0.75,"stop_sequences":["end"],"thinking":{"type":"adaptive"},
			"output_config":{"effort":"medium","format":{"type":"json_schema","schema":` + normalized + `}}}`,
		},
		{
			"messages fixed reasoning budget", Messages,
			`{"thinkingConfig":{"thinkingBudget":1024},"responseMimeType":"text/plain"}`,
			`{"thinking":{"type":"enabled","budget_tokens":1024}}`,
		},
		{
			"messages disabled reasoning", Messages,
			`{"thinkingConfig":{"thinkingBudget":0}}`, `{"thinking":{"type":"disabled"}}`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			body := `{"contents":[{"parts":[{"text":"Describe a bird"}]}],"generationConfig":` + tt.config + `}`
			raw, err := PrepareRequest([]byte(body), tt.protocol, "public", "upstream", false)
			if err != nil {
				t.Fatal(err)
			}
			got := testObject(t, raw)
			for key, want := range testObject(t, []byte(tt.expected)) {
				if !reflect.DeepEqual(got[key], want) {
					t.Errorf("%s = %#v, want %#v", key, got[key], want)
				}
			}
		})
	}
}

func TestGenerationConfigRejectsUnavailableOrInvalidOptions(t *testing.T) {
	tests := []struct {
		name, protocol, config string
		stream                 bool
		want                   error
	}{
		{"object required", ChatCompletions, `[]`, false, ErrMalformed},
		{"positive token limit", Responses, `{"maxOutputTokens":0}`, false, ErrMalformed},
		{"numeric sampling", ChatCompletions, `{"topP":"0.7"}`, false, ErrMalformed},
		{"bounded sampling", Messages, `{"temperature":1.5}`, false, ErrMalformed},
		{"unsupported top K", Responses, `{"topK":1}`, false, ErrUnsupported},
		{"positive top K", Messages, `{"topK":0}`, false, ErrMalformed},
		{"bounded candidates", ChatCompletions, `{"candidateCount":9}`, false, ErrMalformed},
		{"unsupported multiple candidates", Responses, `{"candidateCount":2}`, false, ErrUnsupported},
		{"unsupported stop sequence", Responses, `{"stopSequences":["end"]}`, false, ErrUnsupported},
		{"too many stop sequences", ChatCompletions, `{"stopSequences":["a","b","c","d","e"]}`, false, ErrMalformed},
		{"empty stop sequence", Messages, `{"stopSequences":[""]}`, false, ErrMalformed},
		{"unsupported seed", Messages, `{"seed":31}`, false, ErrUnsupported},
		{"integer seed", ChatCompletions, `{"seed":0.5}`, false, ErrMalformed},
		{"bounded penalty", ChatCompletions, `{"presencePenalty":-3}`, false, ErrMalformed},
		{"numeric penalty", ChatCompletions, `{"frequencyPenalty":true}`, false, ErrMalformed},
		{"unsupported MIME", Responses, `{"responseMimeType":"text/xml"}`, false, ErrUnsupported},
		{"schema needs JSON MIME", Responses, `{"responseSchema":{}}`, false, ErrMalformed},
		{"one response schema", Responses, `{"responseMimeType":"application/json","responseSchema":{},"responseJsonSchema":{}}`, false, ErrMalformed},
		{"messages needs schema", Messages, `{"responseMimeType":"application/json"}`, false, ErrUnsupported},
		{"messages streaming schema unavailable", Messages, `{"responseMimeType":"application/json","responseSchema":{}}`, true, ErrUnsupported},
		{"unsupported responses modality", Responses, `{"responseModalities":["AUDIO"]}`, false, ErrUnsupported},
		{"unsupported toggle", Messages, `{"enableEnhancedCivicAnswers":true}`, false, ErrUnsupported},
		{"unknown field", Messages, `{"futureConfig":true}`, false, ErrUnsupported},
		{"thinking settings object", Responses, `{"thinkingConfig":false}`, false, ErrMalformed},
		{"thinking visibility boolean", Responses, `{"thinkingConfig":{"includeThoughts":1}}`, false, ErrMalformed},
		{"unknown thinking field", Responses, `{"thinkingConfig":{"custom":1}}`, false, ErrUnsupported},
		{"thinking level string", Responses, `{"thinkingConfig":{"thinkingLevel":1}}`, false, ErrMalformed},
		{"unsupported level", Messages, `{"thinkingConfig":{"thinkingLevel":"max"}}`, false, ErrUnsupported},
		{"unsupported minimal level", Messages, `{"thinkingConfig":{"thinkingLevel":"minimal"}}`, false, ErrUnsupported},
		{"mutually exclusive reasoning settings", Responses, `{"thinkingConfig":{"thinkingLevel":"low","thinkingBudget":-1}}`, false, ErrMalformed},
		{"bounded reasoning budget", Messages, `{"thinkingConfig":{"thinkingBudget":-2}}`, false, ErrMalformed},
		{"unsupported fixed reasoning budget", Responses, `{"thinkingConfig":{"thinkingBudget":1024}}`, false, ErrUnsupported},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			body := `{"contents":[{"parts":[{"text":"Hello"}]}],"generationConfig":` + tt.config + `}`
			raw, err := PrepareRequest([]byte(body), tt.protocol, "public", "upstream", tt.stream)
			if !errors.Is(err, tt.want) || raw != nil {
				t.Fatalf("got %s and %v, want %v", raw, err, tt.want)
			}
		})
	}
}

func TestFunctionCallingSelectsDeclaredTools(t *testing.T) {
	const prefix = `{"contents":[{"parts":[{"text":"Check the forecast"}]}],
		"tools":[{"functionDeclarations":[
			{"name":"forecast","description":"Local weather","response":{"type":"OBJECT"}},
			{"name":"clock","parameters":{"type":"OBJECT"}}
		]}],"toolConfig":{"functionCallingConfig":`
	for _, protocol := range []string{ChatCompletions, Responses, Messages} {
		t.Run(protocol, func(t *testing.T) {
			request := func(config string) (object, error) {
				raw, err := PrepareRequest([]byte(prefix+config+`}}`), protocol, "public", "upstream", false)
				if err != nil {
					return nil, err
				}
				return testObject(t, raw), nil
			}
			got, err := request(`{"mode":"ANY","allowedFunctionNames":["forecast"]}`)
			if err != nil {
				t.Fatal(err)
			}
			tools := asArray(got["tools"])
			if len(tools) != 1 {
				t.Fatalf("selected tools = %#v", tools)
			}
			tool := asObject(tools[0])
			switch protocol {
			case ChatCompletions:
				tool = asObject(tool["function"])
			case Messages:
				if asObject(got["tool_choice"])["type"] != "any" || asObject(tool["input_schema"])["type"] != "object" {
					t.Fatalf("unexpected Messages tool configuration %#v", got)
				}
			}
			if tool["name"] != "forecast" || tool["description"] != "Local weather" {
				t.Fatalf("selected tool = %#v", tool)
			}
			if protocol != Messages && (got["tool_choice"] != "required" || asObject(tool["parameters"])["type"] != "object") {
				t.Fatalf("unexpected OpenAI tool configuration %#v", got)
			}

			got, err = request(`{"mode":"NONE"}`)
			if err != nil || got["tools"] != nil {
				t.Fatalf("disabled tools = %#v, %v", got, err)
			}
			got, err = request(`{}`)
			if err != nil || len(asArray(got["tools"])) != 2 {
				t.Fatalf("default tools = %#v, %v", got, err)
			}
			if protocol == Messages && asObject(got["tool_choice"])["type"] != "auto" {
				t.Fatalf("default choice = %#v", got["tool_choice"])
			}
		})
	}
}

func TestFunctionCallingRejectsInvalidSelections(t *testing.T) {
	const prefix = `{"contents":[{"parts":[{"text":"Check the forecast"}]}],
		"tools":[{"functionDeclarations":[{"name":"forecast"}]}],"toolConfig":{"functionCallingConfig":`
	tests := []struct {
		config string
		want   error
	}{
		{`[]`, ErrUnsupported},
		{`{"mode":"AUTO","unexpected":true}`, ErrUnsupported},
		{`{"mode":"AUTO","allowedFunctionNames":["forecast"]}`, ErrUnsupported},
		{`{"mode":"ANY","allowedFunctionNames":true}`, ErrMalformed},
		{`{"mode":"ANY","allowedFunctionNames":["clock"]}`, ErrMalformed},
		{`{"mode":"ANY","allowedFunctionNames":["forecast","forecast"]}`, ErrMalformed},
		{`{"mode":"INVALID"}`, ErrUnsupported},
	}
	for _, tt := range tests {
		t.Run(tt.config, func(t *testing.T) {
			raw, err := PrepareRequest([]byte(prefix+tt.config+`}}`), Responses, "public", "upstream", false)
			if !errors.Is(err, tt.want) || raw != nil {
				t.Fatalf("got %s and %v, want %v", raw, err, tt.want)
			}
		})
	}
}
