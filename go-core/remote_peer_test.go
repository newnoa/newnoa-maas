package main

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"strings"
	"testing"
	"time"
)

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
