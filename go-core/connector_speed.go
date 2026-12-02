package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"strings"
)

type localSpeedExecution struct{}

const localSpeedPath = "/v1/newnoa/model-speed"

type localSpeedMeasurement struct {
	InputTokens            int     `json:"inputTokens"`
	DecodeTokensPerSecond  float64 `json:"decodeTokensPerSecond"`
	OutputTokens           int     `json:"outputTokens"`
	PrefillTokensPerSecond float64 `json:"prefillTokensPerSecond"`
}

func speedBackendRequest(ctx context.Context, client *http.Client, endpoint *url.URL, path, key string, data any, limit int64) ([]byte, error) {
	target := *endpoint
	target.Path = strings.TrimSuffix(modelServiceBase(endpoint.Path), "/v1") + path
	target.RawPath = ""
	payload, err := json.Marshal(data)
	if err != nil {
		return nil, err
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, target.String(), bytes.NewReader(payload))
	if err != nil {
		return nil, err
	}
	request.GetBody = nil
	request.Header.Set("Content-Type", "application/json")
	if key != "" {
		request.Header.Set("Authorization", "Bearer "+key)
	}
	response, err := client.Do(request)
	if err != nil {
		return nil, err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("local runtime returned HTTP %d", response.StatusCode)
	}
	raw, err := io.ReadAll(io.LimitReader(response.Body, limit+1))
	if err != nil || int64(len(raw)) > limit {
		return nil, errors.New("invalid local runtime response")
	}
	return raw, nil
}

func measureLocalSpeed(ctx context.Context, client *http.Client, endpoint *url.URL, model, key string, window int) (localSpeedMeasurement, error) {
	const output = 32
	input := window - output // The input and reserved output stay inside the measured window.
	if window < 4096 || window > 2000000 {
		return localSpeedMeasurement{}, errors.New("invalid context stage")
	}
	var tokens []int
	for repetitions := input; repetitions <= 4*input; repetitions *= 2 {
		// Generate the sample on the provider to avoid transferring megabytes through the gateway.
		sample := strings.Repeat(" blue", repetitions)
		raw, err := speedBackendRequest(ctx, client, endpoint, "/tokenize", key,
			map[string]any{"model": model, "content": sample, "add_special": false, "parse_special": false}, 32<<20)
		var result struct {
			Tokens []int `json:"tokens"`
		}
		if err != nil || json.Unmarshal(raw, &result) != nil {
			return localSpeedMeasurement{}, errors.New("local runtime tokenization unavailable")
		}
		if len(result.Tokens) >= input {
			tokens = result.Tokens[:input]
			break
		}
	}
	if tokens == nil {
		return localSpeedMeasurement{}, errors.New("local runtime did not return enough tokens")
	}
	raw, err := speedBackendRequest(ctx, client, endpoint, "/completion", key,
		map[string]any{"model": model, "prompt": tokens, "n_predict": output, "ignore_eos": true, "cache_prompt": false, "stream": false}, 1<<20)
	var result struct {
		Truncated bool `json:"truncated"`
		Timings   struct {
			Prompt    int     `json:"prompt_n"`
			Cache     *int    `json:"cache_n"`
			Predicted int     `json:"predicted_n"`
			Prefill   float64 `json:"prompt_per_second"`
			Decode    float64 `json:"predicted_per_second"`
		} `json:"timings"`
	}
	if err != nil || json.Unmarshal(raw, &result) != nil {
		return localSpeedMeasurement{}, errors.New("local runtime completion unavailable")
	}
	timings := result.Timings
	if result.Truncated || timings.Prompt != input || timings.Cache == nil || *timings.Cache != 0 ||
		timings.Predicted != output || !(timings.Prefill > 0) || math.IsInf(timings.Prefill, 0) ||
		!(timings.Decode > 0) || math.IsInf(timings.Decode, 0) {
		return localSpeedMeasurement{}, errors.New("local runtime did not measure the complete cold prompt")
	}
	return localSpeedMeasurement{InputTokens: input, OutputTokens: output, DecodeTokensPerSecond: timings.Decode, PrefillTokensPerSecond: timings.Prefill}, nil
}
