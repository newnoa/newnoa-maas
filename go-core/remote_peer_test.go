package main

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	peernet "github.com/newnoa/newnoa-maas/go-server/network"
)

func TestRemoteWakeAllowsColdOverlayAndHonorsCallerDeadline(t *testing.T) {
	const host = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
	const epoch = "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb"
	const operation = "cccccccc-cccc-cccc-cccc-cccccccccccc"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var requested struct{ Overlay bool }
		if err := json.NewDecoder(r.Body).Decode(&requested); err != nil {
			t.Error(err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		response := map[string]any{"available": true, "hostId": host, "hostEpoch": epoch}
		if requested.Overlay {
			response["tailscaleEndpoint"] = "100.64.0.1:18443"
			response["authKey"] = "fixture"
		}
		_ = json.NewEncoder(w).Encode(response)
	}))
	defer server.Close()
	c := newCore(t.TempDir(), server.URL)
	c.control = server.URL
	for _, limit := range []time.Duration{0, 2 * time.Second} {
		ctx := context.Background()
		if limit != 0 {
			var cancel context.CancelFunc
			ctx, cancel = context.WithTimeout(ctx, limit)
			defer cancel()
		}
		path := c.wakeRemotePeer(ctx, "fixture", host, operation, epoch, func(attempt context.Context, _ peernet.OverlayEnrollment, _, _, _, _ string) error {
			deadline, ok := attempt.Deadline()
			if !ok {
				t.Fatal("overlay wake needs a bounded deadline")
			}
			if caller, ok := ctx.Deadline(); ok {
				if !deadline.Equal(caller) {
					t.Fatal("overlay wake must inherit the earlier caller deadline")
				}
			} else if remaining := time.Until(deadline); remaining < 8*time.Second || remaining > 16*time.Second {
				t.Fatalf("overlay wake has %s, want enough time for a cold peer within 16s", remaining)
			}
			return nil
		})
		if path != "tailscale" {
			t.Fatalf("got %q for an acknowledged overlay wake", path)
		}
	}
}

func TestRemoteWakeProofRejectsScopeAndTimeChanges(t *testing.T) {
	binding := remoteWakeBinding{
		account:   "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa",
		host:      "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb",
		epoch:     "cccccccc-cccc-cccc-cccc-cccccccccccc",
		operation: "dddddddd-dddd-dddd-dddd-dddddddddddd",
	}
	secret := strings.Repeat("a", 64)
	key := sha256.Sum256([]byte(secret))
	mac := hmac.New(sha256.New, key[:])
	_, _ = mac.Write([]byte("newnoa-remote-wake/v1\n" + binding.account + "\n" +
		binding.host + "\n" + binding.epoch + "\n" + binding.operation + "\n1000"))
	proof := "1000." + hex.EncodeToString(mac.Sum(nil))
	if !validRemoteWake(secret, binding, proof, time.Unix(1001, 0)) {
		t.Fatal("valid wake rejected")
	}
	if validRemoteWake(secret, binding, proof, time.Unix(1030, 0)) {
		t.Fatal("expired wake accepted")
	}
	binding.operation = "eeeeeeee-eeee-eeee-eeee-eeeeeeeeeeee"
	if validRemoteWake(secret, binding, proof, time.Unix(1001, 0)) {
		t.Fatal("wake accepted for a different operation")
	}
}
