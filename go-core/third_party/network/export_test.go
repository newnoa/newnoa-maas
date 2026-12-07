package network

import (
	"context"
	"strings"
	"testing"
)

func TestNetworkContractDoesNotRequireAControlPlaneOrLocalState(t *testing.T) {
	if _, err := Transport(Route{URL: "http://unsafe.example", Pin: strings.Repeat("a", 64)}); err == nil {
		t.Fatal("accepted an unpinned HTTP peer")
	}
	if _, err := ListenOverlayModel(context.Background(), OverlayEnrollment{}, "invalid", 0); err == nil {
		t.Fatal("accepted invalid provider identity")
	}
}
