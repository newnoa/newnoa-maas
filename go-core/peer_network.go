package main

import peernet "github.com/newnoa/newnoa-maas/go-server/network"

// Core consumes only provider mechanics from the pinned shared network module.
type overlayProvider = peernet.OverlayModelListener
type overlayEnrollment = peernet.OverlayEnrollment
type peerRoute = peernet.Route

var peerTransport = peernet.Transport
var startOverlayProvider = peernet.ListenOverlayModel
var verifiedFRPC = peernet.VerifiedFRPC
