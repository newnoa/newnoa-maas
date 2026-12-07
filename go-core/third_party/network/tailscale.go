package network

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"tailscale.com/ipn/store/mem"
	"tailscale.com/tailcfg"
	"tailscale.com/tsnet"
)

// OverlayPort is the only application listener opened inside the overlay.
const OverlayPort = 18443

var (
	overlayIPv4      = netip.MustParsePrefix("100.64.0.0/10")
	overlayIPv6      = netip.MustParsePrefix("fd7a:115c:a1e0::/48")
	overlayDialSlots = make(chan struct{}, 8)
)

// OverlayEnrollment is issued for one authenticated, short-lived node.
type OverlayEnrollment struct {
	ControlURL string `json:"controlUrl"`
	AuthKey    string `json:"authKey"`
}

func (e OverlayEnrollment) validate() error {
	control, err := url.Parse(e.ControlURL)
	if err != nil || control.Scheme != "https" || control.Hostname() == "" ||
		control.User != nil || control.RawQuery != "" || control.ForceQuery ||
		control.Fragment != "" || (control.Path != "" && control.Path != "/") ||
		e.AuthKey == "" || len(e.AuthKey) > 256 || strings.ContainsAny(e.AuthKey, " \t\r\n") {
		return errors.New("invalid Tailscale enrollment")
	}
	return nil
}

func isOverlayIP(ip netip.Addr) bool {
	return ip.Zone() == "" && (overlayIPv4.Contains(ip) || overlayIPv6.Contains(ip))
}

func validateOverlayEndpoint(raw string) (netip.AddrPort, error) {
	address, err := netip.ParseAddrPort(raw)
	if err != nil || address.Port() != OverlayPort || !isOverlayIP(address.Addr()) {
		return netip.AddrPort{}, errors.New("invalid Tailscale model endpoint")
	}
	return address, nil
}

type tailscaleNode struct {
	server *tsnet.Server
	close  func()
}

func startTailscaleNode(ctx context.Context, enrollment OverlayEnrollment, hostname string) (*tailscaleNode, error) {
	if err := enrollment.validate(); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	dir, err := os.MkdirTemp("", "newnoa-overlay-")
	if err != nil {
		return nil, err
	}
	server := &tsnet.Server{
		Dir:        dir,
		Store:      new(mem.Store),
		Hostname:   hostname,
		ControlURL: enrollment.ControlURL,
		AuthKey:    enrollment.AuthKey,
		Ephemeral:  true,
		Logf:       func(string, ...any) {},
		UserLogf:   func(string, ...any) {},
	}
	closeNode := sync.OnceFunc(func() {
		_ = server.Close()
		_ = os.RemoveAll(dir)
	})
	if _, err := server.Up(ctx); err != nil {
		closeNode()
		return nil, errors.New("Tailscale enrollment did not become ready")
	}
	return &tailscaleNode{server: server, close: closeNode}, nil
}

// OverlayModelListener forwards overlay connections to the connector's pinned TLS listener.
type OverlayModelListener struct {
	address netip.AddrPort
	stop    func()
}

func (l *OverlayModelListener) Endpoint() string { return l.address.String() }
func (l *OverlayModelListener) Close()           { l.stop() }

// ListenOverlayModel exposes only the connector's local model listener through Tailscale.
func ListenOverlayModel(ctx context.Context, enrollment OverlayEnrollment, hostname string, port int) (*OverlayModelListener, error) {
	if port < 1 || port > 65535 {
		return nil, errors.New("invalid local model port")
	}

	start, cancel := context.WithTimeout(ctx, 12*time.Second)
	defer cancel()
	node, err := startTailscaleNode(start, enrollment, hostname)
	if err != nil {
		return nil, err
	}
	ip4, ip6 := node.server.TailscaleIPs()
	ip := ip4
	if !isOverlayIP(ip) {
		ip = ip6
	}
	if !isOverlayIP(ip) {
		node.close()
		return nil, errors.New("Tailscale model address is unavailable")
	}
	address := netip.AddrPortFrom(ip, OverlayPort)
	listener, err := node.server.Listen("tcp", address.String())
	if err != nil {
		node.close()
		return nil, errors.New("Tailscale model listener did not start")
	}

	active, end := context.WithCancel(ctx)
	stop := sync.OnceFunc(func() {
		end()
		_ = listener.Close()
		node.close()
	})
	go func() {
		defer stop()
		wait := context.AfterFunc(active, func() { _ = listener.Close() })
		defer wait()
		local := net.JoinHostPort("127.0.0.1", strconv.Itoa(port))
		dialer := &net.Dialer{Timeout: 2 * time.Second}
		// Bound sockets arriving before the model listener authenticates them.
		slots := make(chan struct{}, 64)
		for {
			incoming, err := listener.Accept()
			if err != nil {
				return
			}
			select {
			case slots <- struct{}{}:
				go func() {
					defer func() { <-slots }()
					conn, err := dialer.DialContext(active, "tcp", local)
					if err != nil {
						_ = incoming.Close()
						return
					}
					forwardOverlayConn(active, incoming, conn)
				}()
			default:
				_ = incoming.Close()
			}
		}
	}()
	return &OverlayModelListener{address: address, stop: stop}, nil
}

func forwardOverlayConn(ctx context.Context, peer, model net.Conn) {
	closeBoth := sync.OnceFunc(func() {
		_ = peer.Close()
		_ = model.Close()
	})
	done := context.AfterFunc(ctx, closeBoth)
	defer done()
	defer closeBoth()

	var copies sync.WaitGroup
	copies.Go(func() { copyOverlayConn(model, peer) })
	copyOverlayConn(peer, model)
	copies.Wait()
}

func copyOverlayConn(destination, source net.Conn) {
	_, _ = io.Copy(destination, source)
	if half, ok := destination.(interface{ CloseWrite() error }); ok {
		_ = half.CloseWrite()
	} else {
		_ = destination.Close()
	}
}

func configuredOverlayRoute(route peerRoute, endpoint string, dial func(context.Context, string, string) (net.Conn, error)) (peerRoute, error) {
	address, err := validateOverlayEndpoint(endpoint)
	if err != nil {
		return peerRoute{}, err
	}
	if dial == nil {
		return peerRoute{}, errors.New("Tailscale dialer is unavailable")
	}
	route.URL = "https://" + address.String()
	route.DirectDial = func(ctx context.Context, network, target string) (net.Conn, error) {
		if network != "tcp" || target != address.String() {
			return nil, errors.New("unexpected Tailscale model destination")
		}
		return dial(ctx, network, target)
	}
	return route, nil
}

// ConnectTailscale establishes a pinned model connection before the request is dispatched.
// The caller supplies enrollment from its trusted authorization service.
func ConnectTailscale(ctx context.Context, route Route, enrollment OverlayEnrollment, endpoint string) (*Connection, error) {
	select {
	case overlayDialSlots <- struct{}{}:
	default:
		return nil, errors.New("Tailscale connection capacity reached")
	}
	release := sync.OnceFunc(func() { <-overlayDialSlots })
	connection, err := connectTailscale(ctx, route, enrollment, endpoint, release)
	if err != nil {
		release()
	}
	return connection, err
}

func connectTailscale(ctx context.Context, route Route, enrollment OverlayEnrollment, endpoint string, release func()) (*Connection, error) {
	if !nodePattern.MatchString(route.NodeID) || route.Epoch < 1 {
		return nil, errors.New("invalid Tailscale model binding")
	}
	address, err := validateOverlayEndpoint(endpoint)
	if err != nil {
		return nil, err
	}
	setup, cancelSetup := context.WithTimeout(ctx, 16*time.Second)
	defer cancelSetup()
	node, err := startTailscaleNode(setup, enrollment, "newnoa-model-gateway")
	if err != nil {
		return nil, err
	}
	overlayRoute, err := configuredOverlayRoute(route, endpoint, node.server.Dial)
	if err != nil {
		node.close()
		return nil, err
	}
	transport, err := peerTransport(overlayRoute)
	if err != nil {
		node.close()
		return nil, err
	}
	closeNode := sync.OnceFunc(func() {
		defer release()
		transport.CloseIdleConnections()
		node.close()
	})
	cancelClose := context.AfterFunc(ctx, closeNode)
	cleanup := func() {
		cancelClose()
		closeNode()
	}
	client := &http.Client{Transport: transport, CheckRedirect: func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}}
	if err := probeTailscaleReady(setup, client, overlayRoute); err != nil {
		cleanup()
		return nil, errors.New("Tailscale model readiness probe failed")
	}
	path := "tailscale-relay"
	if local, err := node.server.LocalClient(); err == nil {
		ping, cancelPing := context.WithTimeout(setup, 800*time.Millisecond)
		defer cancelPing()
		if result, err := local.Ping(ping, address.Addr(), tailcfg.PingDisco); err == nil &&
			result.Err == "" && result.Endpoint != "" && result.DERPRegionID == 0 && result.PeerRelay == "" {
			path = "tailscale-direct"
		}
	}
	return &peerConnection{client: client, url: overlayRoute.URL, path: path, close: cleanup}, nil
}

// A new node can see its peer before the peer path is ready to carry TCP.
func probeTailscaleReady(ctx context.Context, client *http.Client, route peerRoute) error {
	for {
		attempt, cancel := context.WithTimeout(ctx, 3*time.Second)
		err := probePeer(attempt, client, route)
		cancel()
		if !errors.Is(err, context.DeadlineExceeded) || ctx.Err() != nil {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(150 * time.Millisecond):
		}
	}
}

// WakeOverlay notifies an authorized host to fetch its pending remote operation from the API.
func WakeOverlay(ctx context.Context, enrollment OverlayEnrollment, endpoint, pin, operation, proof string) error {
	select {
	case overlayDialSlots <- struct{}{}:
		defer func() { <-overlayDialSlots }()
	default:
		return errors.New("Tailscale connection capacity reached")
	}
	node, err := startTailscaleNode(ctx, enrollment, "newnoa-agent-caller")
	if err != nil {
		return err
	}
	defer node.close()
	route, err := configuredOverlayRoute(peerRoute{Pin: pin}, endpoint, node.server.Dial)
	if err != nil {
		return err
	}
	return WakeRemotePeer(ctx, route, operation, proof)
}

// WakeRemotePeer sends only the operation identity and the API-issued wake proof.
func WakeRemotePeer(ctx context.Context, route Route, operation, proof string) error {
	if !nodePattern.MatchString(operation) || len(proof) > 76 {
		return errors.New("invalid remote wake")
	}
	transport, err := peerTransport(route)
	if err != nil {
		return err
	}
	defer transport.CloseIdleConnections()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(route.URL, "/")+"/peer/agent/wake", nil)
	if err != nil {
		return err
	}
	req.Header.Set("X-NewNoa-Operation", operation)
	req.Header.Set("X-NewNoa-Wake", proof)
	res, err := transport.RoundTrip(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusNoContent {
		return errors.New("remote host did not acknowledge wake")
	}
	return nil
}
