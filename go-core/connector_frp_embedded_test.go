//go:build newnoa_embedded_frp

package main

import (
	"context"
	"os"
	"path/filepath"
	"testing"
)

func TestEmbeddedFRPRejectsInvalidConfigBeforeStarting(t *testing.T) {
	const malformed = `serverAddr = [`
	const invalid = `
serverAddr = "127.0.0.1"
serverPort = 12345
transport.protocol = "unsupported"
`
	for _, tc := range []struct {
		name   string
		config string
	}{
		{"invalid TOML", malformed},
		{"unsupported transport", invalid},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "frpc.toml")
			if err := os.WriteFile(path, []byte(tc.config), 0600); err != nil {
				t.Fatal(err)
			}
			process, err := startEmbeddedFRP(context.Background(), path)
			if process.stop != nil {
				process.stop()
			}
			if err == nil || process.done != nil {
				t.Fatalf("rejected config started an FRP service: %v", err)
			}
		})
	}
}
