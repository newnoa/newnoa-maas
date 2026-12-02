package network

import "testing"

func TestGeminiRequestRequiresNonemptyParts(t *testing.T) {
	for _, raw := range []string{
		`{"contents":[null]}`,
		`{"contents":[{}]}`,
		`{"contents":[{"parts":[]}]}`,
		`{"contents":[{"parts":[null]}]}`,
		`{"contents":[{"parts":[{}]}]}`,
	} {
		if err := ValidateGeminiMedia([]byte(raw), false, false, false); err == nil {
			t.Errorf("accepted empty Gemini content: %s", raw)
		}
	}
}

func TestGeminiMediaDoesNotAcceptAmbiguousJSON(t *testing.T) {
	for _, raw := range []string{
		`{"contents":[{"parts":[{"text":"safe"}]}],"contents":[{"parts":[{}]}]}`,
		`{"Contents":[{"parts":[{"text":"safe"}]}],"contents":[{"parts":[{}]}]}`,
		`{"contents":[{"parts":[{"inlineData":{"mimeType":"image/png","mimeType":"audio/ogg"}}]}]}`,
		`{"contents":[{"parts":[{"inlineData":{"Mimetype":"image/png","mimeType":"audio/ogg"}}]}]}`,
		`{"contents":[{"parts":[{"text":"ok"}]}],"systemInstruction":{},"system_instruction":{}}`,
	} {
		if err := ValidateGeminiMedia([]byte(raw), false, true, false); err == nil {
			t.Errorf("accepted ambiguous Gemini JSON: %s", raw)
		}
	}
	const tool = `{"contents":[{"parts":[{"text":"ok"}]}],"tools":[{"functionDeclarations":[{"name":"inspect","parameters":{"properties":{"Model":{"type":"string"}}}}]}]}`
	if err := ValidateGeminiMedia([]byte(tool), false, false, false); err != nil {
		t.Fatalf("tool property was interpreted as a request field: %v", err)
	}
}

func TestGeminiMediaFollowsModelCapabilities(t *testing.T) {
	req := func(field, mimeType string) []byte {
		return []byte(`{"contents":[{"parts":[{"` + field + `":{"mimeType":"` + mimeType + `","data":"YQ=="}}]}]}`)
	}
	for _, tc := range []struct {
		field, mime          string
		images, audio, video bool
		valid                bool
	}{
		{"inlineData", "image/png", true, false, false, true},
		{"inlineData", "image/png", false, true, true, false},
		{"inlineData", "audio/wav", false, true, false, true},
		{"fileData", "video/mp4", false, false, true, true},
		{"fileData", "application/pdf", true, true, true, false},
		{"inlineData", "", true, true, true, false},
		{"inline_data", "video/mp4", false, true, false, false},
	} {
		if err := ValidateGeminiMedia(req(tc.field, tc.mime), tc.images, tc.audio, tc.video); (err == nil) != tc.valid {
			t.Errorf("%s %s: got %v, want valid=%v", tc.field, tc.mime, err, tc.valid)
		}
	}
}
