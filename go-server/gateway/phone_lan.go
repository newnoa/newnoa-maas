package main

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/google/uuid"
)

const phoneLanPreparePath = "/v1/phone/lan/prepare"

type phoneLanPreparation struct {
	Model    string          `json:"model"`
	Path     string          `json:"path"`
	NodeID   string          `json:"nodeId"`
	Epoch    int64           `json:"epoch"`
	Revision int64           `json:"revision"`
	Pin      string          `json:"certificateSha256"`
	Request  json.RawMessage `json:"request"`
}

func parsePhoneLanPreparation(r *http.Request, raw []byte) (phoneLanPreparation, error) {
	var binding phoneLanPreparation
	invalid := errors.New("invalid phone LAN preparation")
	if r.URL.RawQuery != "" || r.URL.ForceQuery || len(r.Header.Values("Idempotency-Key")) != 1 ||
		strings.TrimSpace(r.Header.Get("Idempotency-Key")) == "" || json.Unmarshal(raw, &binding) != nil ||
		binding.Epoch < 1 || binding.Revision < 1 || !canonicalUUID(binding.Model) || !canonicalUUID(binding.NodeID) {
		return binding, invalid
	}
	pin, err := hex.DecodeString(binding.Pin)
	if err != nil || len(pin) != 32 || binding.Pin != strings.ToLower(binding.Pin) {
		return binding, invalid
	}
	switch binding.Path {
	case "/v1/chat/completions", "/v1/responses", "/v1/messages":
	default:
		return binding, invalid
	}
	var inner struct{ Model string }
	if json.Unmarshal(binding.Request, &inner) != nil || inner.Model != binding.Model {
		return binding, invalid
	}
	return binding, nil
}

func (g *gateway) preparePhoneLan(w http.ResponseWriter, ctx context.Context, params map[string]any, binding phoneLanPreparation, encoded []byte) {
	params["attemptId"] = uuid.NewString()
	params["nodeId"], params["epoch"], params["transportPath"] = binding.NodeID, binding.Epoch, "direct"
	params["callerLanRevision"], params["callerLanPin"] = binding.Revision, binding.Pin
	var dispatch dispatchResult
	err := g.control(ctx, "/dispatches", params, &dispatch)
	if err == nil && (!canonicalUUID(dispatch.ID) || !strings.HasPrefix(dispatch.Permit, "permit_") ||
		len(dispatch.Permit) > 100 || dispatch.NodeID == nil || *dispatch.NodeID != binding.NodeID ||
		dispatch.Epoch != binding.Epoch || dispatch.Revision != binding.Revision ||
		dispatch.AdmissionStatus != "reserved" || !dispatch.Membership.Applies) {
		err = errors.New("invalid phone LAN dispatch response")
	}
	if err != nil {
		g.compensateDispatchDelivery(ctx, params, err)
		controlFailure(w, err)
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("X-Newnoa-Request", dispatch.ID)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"requestId": dispatch.ID, "permit": dispatch.Permit, "gatewayId": g.id,
		"nodeId": binding.NodeID, "epoch": binding.Epoch, "revision": binding.Revision,
		"request": string(encoded),
	})
}

func canonicalUUID(value string) bool {
	parsed, err := uuid.Parse(value)
	return err == nil && parsed.String() == value
}

func (g *gateway) phoneLanTarget(w http.ResponseWriter, r *http.Request, raw []byte, secret string) {
	var body map[string]string
	if r.URL.RawQuery != "" || r.URL.ForceQuery || json.Unmarshal(raw, &body) != nil || len(body) != 1 {
		fail(w, http.StatusBadRequest, "A model ID is required")
		return
	}
	model, err := uuid.Parse(body["model"])
	if err != nil || model.String() != body["model"] {
		fail(w, http.StatusBadRequest, "A model ID is required")
		return
	}
	var target struct {
		Available      bool   `json:"available"`
		URL            string `json:"url,omitempty"`
		Fingerprint    string `json:"certificateSha256,omitempty"`
		CertificateDER string `json:"certificateDer,omitempty"`
		NodeID         string `json:"nodeId,omitempty"`
		Epoch          int64  `json:"epoch,omitempty"`
		Revision       int64  `json:"revision,omitempty"`
	}
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	if err := g.control(ctx, "/phone-lan/target", map[string]any{"secret": secret, "model": model.String(), "gatewayId": g.id}, &target); err != nil {
		controlFailure(w, err)
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(target)
}
