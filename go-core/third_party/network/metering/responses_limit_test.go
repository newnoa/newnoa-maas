package metering

import (
	"errors"
	"strings"
	"testing"
)

const outputLimitFixture = `{"status":"incomplete","incomplete_details":{"reason":"max_output_tokens"},"output":[{"type":"message","content":[{"type":"output_text","text":"hello"}]}],"usage":{"input_tokens":12,"output_tokens":3}}`

func outputLimitEvent(event, kind, outcome string) string {
	prefix := ""
	if event != "" {
		prefix = "event: " + event + "\n"
	}
	return prefix + `data: {"type":"` + kind + `","response":` + outcome + "}\n\n"
}

func TestResponsesOutputLimitIsOptInForJSONAndSSE(t *testing.T) {
	for _, tc := range []struct {
		name, body string
		stream     bool
	}{
		{"json", outputLimitFixture, false},
		{"sse", outputLimitEvent("response.incomplete", "response.incomplete", outputLimitFixture), true},
		{"data-only", outputLimitEvent("", "response.incomplete", outputLimitFixture), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, optIn := range []bool{false, true} {
				m := newTest(t, "gpt-4", "/v1/responses")
				if optIn {
					m.AllowResponsesOutputLimit()
				}
				ready, err := m.Feed([]byte(tc.body))
				if err == nil && !tc.stream {
					ready, err = m.Finish()
				}
				if !optIn {
					if !errors.Is(err, ErrProtocol) || len(ready) != 0 {
						t.Fatalf("unrequested incomplete behavior accepted: %q %v", ready, err)
					}
					continue
				}
				if err != nil || string(ready) != tc.body {
					t.Fatalf("explicit output limit rejected or changed: %q %v", ready, err)
				}
				s := m.Snapshot()
				if s.Reported == nil || !s.TerminalUsage || !s.ResponseStarted {
					t.Fatalf("output-limit evidence not complete: %+v", s)
				}
				requireCount(t, s.Reported.InputTokens, 12)
				requireCount(t, s.Reported.OutputTokens, 3)
			}
		})
	}
}

func TestResponsesOutputLimitRejectsOtherIncompleteStatuses(t *testing.T) {
	for _, body := range []string{
		strings.Replace(outputLimitFixture, "max_output_tokens", "content_filter", 1),
		outputLimitEvent("response.incomplete", "response.completed", outputLimitFixture),
		outputLimitEvent("response.completed", "response.incomplete", outputLimitFixture),
		outputLimitEvent("response.incomplete", "response.incomplete", strings.Replace(outputLimitFixture, "incomplete", "completed", 1)),
		outputLimitEvent("response.incomplete", "response.incomplete", strings.Replace(outputLimitFixture, `"status":"incomplete"`, `"status":"incomplete","error":{}`, 1)),
		outputLimitEvent("response.incomplete", "response.incomplete", strings.Replace(outputLimitFixture, "max_output_tokens", "content_filter", 1)),
	} {
		m := newTest(t, "gpt-4", "/v1/responses")
		m.AllowResponsesOutputLimit()
		ready, err := m.Feed([]byte(body))
		if err == nil {
			ready, err = m.Finish()
		}
		if !errors.Is(err, ErrProtocol) || len(ready) != 0 {
			t.Fatalf("unexpected incomplete result: %q %v", ready, err)
		}
	}
}

func TestReportedUsageOnlyRetainsChecksWithoutEstimates(t *testing.T) {
	m, err := New("gpt-4", "/v1/responses", []byte(`{"input":"hello"}`))
	if err != nil {
		t.Fatal(err)
	}
	requireCount(t, m.Snapshot().EstimatedInputTokens, 1)
	m.ReportedUsageOnly()
	m.AllowResponsesOutputLimit()
	delta := "data: {\"type\":\"response.output_text.delta\",\"output_index\":0,\"content_index\":0,\"delta\":\"hello\"}\n\n"
	if out, err := m.Feed([]byte(delta)); err != nil || string(out) != delta {
		t.Fatalf("delta rejected: %q %v", out, err)
	}
	s := m.Snapshot()
	if s.EstimatedInputTokens != nil || s.EstimatedOutputTokens != nil || s.Reported != nil ||
		!s.ResponseStarted || s.TerminalUsage ||
		s.Estimator != "reported-only-v1" || s.Encoding != "unavailable" {
		t.Fatalf("observed content must not become estimated usage: %+v", s)
	}
	terminal := outputLimitEvent("response.incomplete", "response.incomplete", outputLimitFixture)
	if _, err := m.Feed([]byte(terminal)); err != nil {
		t.Fatal(err)
	}
	s = m.Snapshot()
	if s.EstimatedInputTokens != nil || s.EstimatedOutputTokens != nil || s.Reported == nil || !s.TerminalUsage {
		t.Fatalf("lost actual output-limit evidence: %+v", s)
	}
	requireCount(t, s.Reported.InputTokens, 12)
	requireCount(t, s.Reported.OutputTokens, 3)

	m = newTest(t, "gpt-4", "/v1/responses")
	m.ReportedUsageOnly()
	m.AllowResponsesOutputLimit()
	if _, err := m.Feed([]byte(delta)); err != nil {
		t.Fatal(err)
	}
	bad := strings.Replace(terminal, "hello", "different", 1)
	if forward, err := m.Feed([]byte(bad)); !errors.Is(err, ErrProtocol) || len(forward) != 0 {
		t.Fatalf("contradictory terminal content accepted: %q %v", forward, err)
	}
}
