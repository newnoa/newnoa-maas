package network

import (
	"strings"
	"testing"
)

func TestFallbackEvidenceRedactsSplitLogsAndBoundsOutput(t *testing.T) {
	tail := &peerLogTail{secrets: []string{"sensitive-custom-value"}}
	tail.Write([]byte(strings.Repeat("x", 9000) + "\nconsumerKey=nn_"))
	tail.Write([]byte("private secretKey=" + strings.Repeat("a", 64) + " sensitive-custom-value"))
	got := tail.snapshot()
	if strings.Contains(got, "nn_private") || strings.Contains(got, strings.Repeat("a", 64)) || strings.Contains(got, "sensitive-custom-value") || len([]rune(got)) > 2048 {
		t.Fatal("unsafe log snapshot")
	}
	if !strings.Contains(got, "[redacted]") {
		t.Fatal("redaction marker missing")
	}
}
