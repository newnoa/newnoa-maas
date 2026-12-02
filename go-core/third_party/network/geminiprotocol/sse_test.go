package geminiprotocol

import (
	"bytes"
	"strings"
	"testing"
)

func TestSSEBridgeTranslatesSplitFramesAndMultilineData(t *testing.T) {
	bridge, err := NewSSEBridge(ChatCompletions, "public")
	if err != nil {
		t.Fatal(err)
	}
	fixture := strings.Join([]string{
		": heartbeat\r\n\r\n",
		"data: {\"choices\":[\r\ndata: {\"index\":0,\"delta\":{\"content\":\"Hello\"},\"finish_reason\":null}]}\r\n\r\n",
		"data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n",
		"data: [DONE]\n\n",
	}, "")
	var output bytes.Buffer
	for i := range fixture {
		data, err := bridge.Feed([]byte(fixture[i:i+1]), i+1 == len(fixture))
		if err != nil {
			t.Fatal(err)
		}
		output.Write(data)
	}
	if !bridge.Complete() || strings.Count(output.String(), "data: ") != 2 ||
		!strings.Contains(output.String(), `"text":"Hello"`) ||
		!strings.Contains(output.String(), `"finishReason":"STOP"`) ||
		strings.Contains(output.String(), "[DONE]") {
		t.Fatalf("unknown or invalid completion: %q", output.String())
	}
}

func TestSSEBridgeRejectsTruncation(t *testing.T) {
	for _, fixture := range []string{
		"data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"Hello\"},\"finish_reason\":null}]}\n\n",
		"data: [DONE]\n",
		"data: " + strings.Repeat("a", maxSSEEvent),
	} {
		bridge, err := NewSSEBridge(ChatCompletions, "public")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := bridge.Feed([]byte(fixture), false); err != nil {
			continue
		}
		if _, err := bridge.Feed(nil, true); err == nil || bridge.Complete() {
			t.Fatal("truncated stream accepted")
		}
	}
}
