package network

import (
	"context"
	"errors"
	"io"
	"net"
	"testing"
	"time"
)

func TestOverlayEnrollmentRequiresExplicitSecureControl(t *testing.T) {
	for _, input := range []OverlayEnrollment{
		{AuthKey: "test-key"},
		{ControlURL: "http://control.example", AuthKey: "test-key"},
		{ControlURL: "https://me:secret@control.example", AuthKey: "test-key"},
		{ControlURL: "https://control.example", AuthKey: ""},
		{ControlURL: "https://control.example", AuthKey: "secret\n"},
		{ControlURL: "https://control.example/path", AuthKey: "test-key"},
	} {
		if err := input.validate(); err == nil {
			t.Fatal("accepted invalid enrollment")
		}
	}
	input := OverlayEnrollment{ControlURL: "https://control.example:8443", AuthKey: "test-key"}
	if err := input.validate(); err != nil {
		t.Fatal(err)
	}
}

func TestOverlayOnlyDialsAssignedPeerPort(t *testing.T) {
	valid := "100.74.10.20:18443"
	for _, addr := range []string{valid, "[fd7a:115c:a1e0::cafe]:18443"} {
		if _, err := validateOverlayEndpoint(addr); err != nil {
			t.Fatalf("rejecting %s: %v", addr, err)
		}
	}
	for _, addr := range []string{"127.0.0.1:18443", "100.74.10.20:80", "example.org:18443", "[fd00::1]:18443", "100.74.10.20", "100.74.10.20:65536"} {
		if _, err := validateOverlayEndpoint(addr); err == nil {
			t.Fatalf("accepted %s", addr)
		}
	}
}

func TestOverlayForwarderClosesActiveConnectionsOnCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	model, peer := net.Pipe()
	local, upstream := net.Pipe()
	defer model.Close()
	defer upstream.Close()
	done := make(chan struct{})
	go func() {
		forwardOverlayConn(ctx, peer, local)
		close(done)
	}()
	if err := model.SetDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	go func() { _, _ = upstream.Write([]byte("model")) }()
	buf := make([]byte, 5)
	if _, err := io.ReadFull(model, buf); err != nil || string(buf) != "model" {
		t.Fatalf("model bytes %q, %v", buf, err)
	}
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("forwarder stayed open after lease cancellation")
	}
	if _, err := model.Read(buf); !errors.Is(err, io.EOF) && !errors.Is(err, net.ErrClosed) {
		t.Fatalf("model connection remained open: %v", err)
	}
}

func TestOverlayRouteKeepsDestinationAndPin(t *testing.T) {
	route := peerRoute{URL: "https://192.168.1.2:8123", Pin: "ef"}
	if _, err := configuredOverlayRoute(route, "1.1.1.1:18443", nil); err == nil {
		t.Fatal("accepted a destination outside the overlay")
	}
	dial := func(_ context.Context, network, address string) (net.Conn, error) {
		if network != "tcp" || address != "100.64.0.1:18443" {
			t.Fatalf("dialed %s %s", network, address)
		}
		return nil, io.EOF
	}
	configured, err := configuredOverlayRoute(route, "100.64.0.1:18443", dial)
	if err != nil {
		t.Fatal(err)
	}
	if configured.URL != "https://100.64.0.1:18443" || configured.Pin != route.Pin {
		t.Fatalf("configured route %+v", configured)
	}
	if _, err := configured.DirectDial(context.Background(), "tcp", "100.64.0.1:18443"); !errors.Is(err, io.EOF) {
		t.Fatal(err)
	}
	if _, err := configured.DirectDial(context.Background(), "tcp", "100.64.0.2:18443"); err == nil {
		t.Fatal("accepted a different destination")
	}
}

func TestCellularRouteSkipsLANAndAttemptsOverlayBeforeFRP(t *testing.T) {
	stop := errors.New("stop before launching FRP visitor")
	overlayFailed := false
	route := Route{
		NodeID: "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee", Epoch: 1,
		URL: "https://127.0.0.1:18001", Pin: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
		Cellular: true, TailscaleEndpoint: "100.64.0.1:18443", Tunnel: &Tunnel{},
		DirectDial: func(context.Context, string, string) (net.Conn, error) {
			t.Error("cellular route tried LAN")
			return nil, stop
		},
	}
	_, err := ConnectWithTailscale(context.Background(), route, route.NodeID, "fixture",
		func(e *Fallback) error {
			if !overlayFailed || len(e.Events) != 2 || e.Events[0].Code != "policy_skipped" || e.Events[1].Stage != "tailscale" {
				t.Fatalf("FRP selected out of order: %+v", e.Events)
			}
			return stop
		}, func(context.Context) (OverlayEnrollment, error) {
			overlayFailed = true
			return OverlayEnrollment{}, stop
		})
	if !errors.Is(err, stop) {
		t.Fatal(err)
	}
}
