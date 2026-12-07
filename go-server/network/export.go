// Package network owns pinned peer transports and encrypted FRP connections.
// Authentication, admission, settlement and durable evidence belong to the API callers.
package network

import (
	"context"
	"errors"
	"net/http"
)

type Route = peerRoute
type Tunnel = peerTunnel
type Fallback = peerFallback
type EvidenceEvent = peerEvidenceEvent
type Connection = peerConnection

func Transport(route Route) (*http.Transport, error) { return peerTransport(route) }
func VerifiedFRPC() (string, error)                  { return verifiedFRPC() }
func Connect(ctx context.Context, route Route, deployment, key string, record func(*Fallback) error) (*Connection, error) {
	return selectPeerRoute(ctx, route, deployment, key, record, "auto", nil)
}

// ConnectLAN checks the authorized peer origin, certificate, node and epoch.
// The caller supplies its address policy in Route.DirectDial. No inference or fallback is attempted.
func ConnectLAN(ctx context.Context, route Route) (*Connection, error) {
	if route.DirectDial == nil || !nodePattern.MatchString(route.NodeID) || route.Epoch < 1 {
		return nil, errors.New("LAN requires a dial policy and a current peer binding")
	}
	transport, err := peerTransport(route)
	if err != nil {
		return nil, err
	}
	return connectPeerLAN(ctx, route, transport)
}

func ConnectFRP(ctx context.Context, route Route, deployment, key string, record func(*Fallback) error) (*Connection, error) {
	return selectPeerRoute(ctx, route, deployment, key, record, "frp", nil)
}
func (c *peerConnection) Client() *http.Client { return c.client }
func (c *peerConnection) URL() string          { return c.url }
func (c *peerConnection) Path() string         { return c.path }
func (c *peerConnection) Close()               { c.close() }
func (c *peerConnection) Fallback() *Fallback  { return c.fallback }
