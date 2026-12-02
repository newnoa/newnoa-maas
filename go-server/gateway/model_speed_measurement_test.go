package main

import (
	"errors"
	"io"
	"strings"
	"testing"
)

type failedSpeedMeasurementReader struct{}

func (failedSpeedMeasurementReader) Read([]byte) (int, error) {
	return 0, errors.New("measurement read failed")
}

func TestParseSpeedMeasurementRequiresCompleteRuntimeData(t *testing.T) {
	const window = 4096
	const valid = `{"inputTokens":3968,"outputTokens":128,"decodeTokensPerSecond":31.5,"prefillTokensPerSecond":120.75}`
	result := parseSpeedMeasurement(strings.NewReader(valid), window)
	if result.Status != "succeeded" || result.InputTokens != 3968 || result.OutputTokens != 128 ||
		result.DecodeTokensPerSecond != 31.5 || result.PrefillTokensPerSecond != 120.75 {
		t.Fatalf("unexpected benchmark result: %+v", result)
	}

	for name, body := range map[string]io.Reader{
		"read failure":         failedSpeedMeasurementReader{},
		"oversized response":   strings.NewReader(valid + strings.Repeat(" ", 4096)),
		"invalid JSON":         strings.NewReader("{"),
		"missing prompt":       strings.NewReader(strings.Replace(valid, "3968", "0", 1)),
		"one output token":     strings.NewReader(strings.Replace(valid, "128", "1", 1)),
		"no context left":      strings.NewReader(strings.Replace(valid, "128", "4096", 1)),
		"wrong window":         strings.NewReader(strings.Replace(valid, "3968", "3967", 1)),
		"invalid decode rate":  strings.NewReader(strings.Replace(valid, "31.5", "0", 1)),
		"invalid prefill rate": strings.NewReader(strings.Replace(valid, "120.75", "0", 1)),
	} {
		t.Run(name, func(t *testing.T) {
			result := parseSpeedMeasurement(body, window)
			if result.Status != "failed" || result.Error == "" || result.InputTokens != 0 || result.OutputTokens != 0 {
				t.Fatalf("invalid measurement was exposed: %+v", result)
			}
		})
	}
}
