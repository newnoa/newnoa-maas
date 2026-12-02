package network

import (
	"encoding/json"
	"errors"
)

type GeminiEvidence struct {
	Input, Output, Cached *int64
	Terminal              bool
	candidates, thoughts  *int64
}

// Observe records native Gemini response evidence without replacing unknown counts with zero.
func (e *GeminiEvidence) Observe(data []byte) error {
	var response struct {
		Error      json.RawMessage `json:"error"`
		Candidates []struct {
			Finish string `json:"finishReason"`
		} `json:"candidates"`
		Feedback *struct {
			Reason string `json:"blockReason"`
		} `json:"promptFeedback"`
		Usage *struct {
			Input   *int64 `json:"promptTokenCount"`
			Output  *int64 `json:"candidatesTokenCount"`
			Cached  *int64 `json:"cachedContentTokenCount"`
			Thought *int64 `json:"thoughtsTokenCount"`
		} `json:"usageMetadata"`
	}
	if err := json.Unmarshal(data, &response); err != nil || len(response.Error) != 0 && string(response.Error) != "null" ||
		response.Candidates == nil && response.Feedback == nil && response.Usage == nil {
		return errors.New("invalid Gemini response")
	}
	for _, candidate := range response.Candidates {
		if candidate.Finish != "" && candidate.Finish != "FINISH_REASON_UNSPECIFIED" {
			e.Terminal = true
		}
	}
	if response.Feedback != nil && response.Feedback.Reason != "" && response.Feedback.Reason != "BLOCK_REASON_UNSPECIFIED" {
		e.Terminal = true
	}
	if u := response.Usage; u != nil {
		for _, count := range []*int64{u.Input, u.Output, u.Cached, u.Thought} {
			if count != nil && (*count < 0 || *count > 1_000_000_000) {
				return errors.New("invalid Gemini usage")
			}
		}
		if u.Input != nil {
			e.Input = u.Input
		}
		if u.Output != nil {
			e.candidates = u.Output
		}
		if u.Thought != nil {
			e.thoughts = u.Thought
		}
		if e.candidates != nil {
			output := *e.candidates
			if e.thoughts != nil {
				output += *e.thoughts
			}
			if output > 1_000_000_000 {
				return errors.New("invalid Gemini output usage")
			}
			e.Output = &output
		}
		if u.Cached != nil {
			e.Cached = u.Cached
		}
		if e.Input != nil && e.Cached != nil && *e.Cached > *e.Input {
			return errors.New("invalid Gemini cache usage")
		}
	}
	return nil
}
