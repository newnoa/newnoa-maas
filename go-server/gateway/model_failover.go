package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"time"
)

const modelFailoverHeader = "X-Newnoa-Failover"

func (g *gateway) recordModelFailoverRefusal(ctx context.Context, request, permit, reason string) bool {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	var ack struct {
		Recorded bool `json:"recorded"`
	}
	err := g.control(ctx, "/requests/"+request+"/model-failover-refusal", map[string]any{
		"gatewayId": g.id, "permit": permit, "reason": reason,
	}, &ack)
	return err == nil && ack.Recorded
}

func modelFailoverAdmission(err error) string {
	var rejection *controlError
	if !errors.As(err, &rejection) {
		return ""
	}
	switch rejection.status {
	case http.StatusTooManyRequests, http.StatusRequestTimeout:
		return "concurrency"
	case http.StatusPaymentRequired:
		if rejection.diagnosticID != "" {
			return "points"
		}
	case http.StatusServiceUnavailable:
		var detail struct {
			Error struct {
				Code string `json:"code"`
			} `json:"error"`
		}
		if json.Unmarshal(rejection.body, &detail) == nil {
			switch detail.Error.Code {
			case "model_node_unavailable", "model_pool_backup_unavailable":
				return "unavailable"
			}
		}
	}
	return ""
}

func modelFailoverControlFailure(w http.ResponseWriter, err error, modelType string) {
	if modelType == "llm" {
		if reason := modelFailoverAdmission(err); reason != "" {
			w.Header().Set(modelFailoverHeader, reason)
		}
	}
	controlFailure(w, err)
}

func modelFailoverConnectionFailure(w http.ResponseWriter, r *http.Request, modelType, message string) {
	if _, paired := r.Context().Value(proxySessionContext{}).(string); paired && modelType == "llm" && r.Context().Err() == nil {
		w.Header().Set(modelFailoverHeader, "unavailable")
	}
	fail(w, http.StatusServiceUnavailable, message)
}
