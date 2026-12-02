package network

import "testing"

func TestNativeGeminiEvidenceCombinesUsageAcrossFrames(t *testing.T) {
	var evidence GeminiEvidence
	observe := func(body string) {
		t.Helper()
		if err := evidence.Observe([]byte(body)); err != nil {
			t.Fatal(err)
		}
	}
	observe(`{"candidates":[{"finishReason":"FINISH_REASON_UNSPECIFIED"}],"usageMetadata":{"thoughtsTokenCount":5}}`)
	if evidence.Terminal || evidence.Output != nil || evidence.Input != nil || evidence.Cached != nil {
		t.Fatalf("invented terminal or token evidence: %+v", evidence)
	}
	observe(`{"usageMetadata":{"promptTokenCount":12,"cachedContentTokenCount":0}}`)
	observe(`{"candidates":[{"finishReason":"STOP"}],"usageMetadata":{"candidatesTokenCount":7}}`)
	if !evidence.Terminal || evidence.Output == nil || *evidence.Output != 12 ||
		evidence.Input == nil || *evidence.Input != 12 || evidence.Cached == nil || *evidence.Cached != 0 {
		t.Fatalf("unexpected terminal usage: %+v", evidence)
	}
}

func TestNativeGeminiEvidenceRecognizesPromptFeedback(t *testing.T) {
	var evidence GeminiEvidence
	if err := evidence.Observe([]byte(`{"promptFeedback":{"blockReason":"BLOCK_REASON_UNSPECIFIED"}}`)); err != nil || evidence.Terminal {
		t.Fatalf("unspecified reason ended the response: %+v, %v", evidence, err)
	}
	if err := evidence.Observe([]byte(`{"promptFeedback":{"blockReason":"SAFETY"}}`)); err != nil || !evidence.Terminal {
		t.Fatalf("block reason failed to end the response: %+v, %v", evidence, err)
	}
}

func TestNativeGeminiEvidenceRejectsInvalidUsage(t *testing.T) {
	for _, body := range []string{
		`{"error":{"message":"provider unavailable"}}`,
		`{"unrelated":true}`,
		`{"usageMetadata":{"promptTokenCount":-1}}`,
		`{"usageMetadata":{"candidatesTokenCount":1000000000,"thoughtsTokenCount":1}}`,
		`{"usageMetadata":{"promptTokenCount":12,"cachedContentTokenCount":13}}`,
	} {
		t.Run(body, func(t *testing.T) {
			var evidence GeminiEvidence
			if err := evidence.Observe([]byte(body)); err == nil {
				t.Fatal("accepted invalid evidence")
			}
		})
	}
}
