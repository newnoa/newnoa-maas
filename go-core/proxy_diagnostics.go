package main

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"time"
)

// Probe the fixed catalog route using the active account's charity key. Never
// return credentials or count credential lookup as proxy latency.
func (c *core) diagnoseProxy() map[string]any {
	started := time.Now()
	c.mu.Lock()
	server := c.server
	result := map[string]any{"address": c.proxyAddress(), "checkedAt": started.UTC().Format(time.RFC3339Nano), "status": "stopped", "durationMs": int64(0)}
	c.mu.Unlock()
	if server == nil {
		return result
	}
	c.proxySessionMu.RLock()
	session, ctx := c.proxySession, c.proxySessionContext
	c.proxySessionMu.RUnlock()
	if ctx == nil {
		ctx = context.Background()
	}
	key := c.localKey
	if session != "" {
		var keys []struct{ ID, SystemKind string }
		lookup, cancel := context.WithTimeout(ctx, 8*time.Second)
		defer cancel()
		result["status"] = "charity_key_unavailable"
		if c.remoteHTTP(lookup, http.MethodGet, "/me/api-keys", session, nil, nil, &keys) != nil {
			return result
		}
		var credential struct{ Secret string }
		for _, candidate := range keys {
			if candidate.SystemKind != "charity" || !nodePattern.MatchString(candidate.ID) {
				continue
			}
			if c.remoteHTTP(lookup, http.MethodPost, "/me/api-keys/"+candidate.ID+"/copy-secret", session, nil, nil, &credential) != nil {
				return result
			}
			break
		}
		if !validAPIKey(credential.Secret) {
			return result
		}
		key = credential.Secret
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.server != server {
		result["status"] = "unavailable"
		return result
	}
	client := &http.Client{Timeout: 4 * time.Second, Transport: &http.Transport{Proxy: nil, DisableKeepAlives: true}, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	defer client.CloseIdleConnections()
	request, _ := http.NewRequestWithContext(ctx, http.MethodGet, c.proxyBaseURL()+"/v1/models", nil)
	request.Header.Set("Authorization", "Bearer "+key)
	started = time.Now()
	response, err := client.Do(request)
	result["durationMs"] = time.Since(started).Milliseconds()
	result["status"] = "unavailable"
	if err != nil {
		return result
	}
	defer response.Body.Close()
	result["httpStatus"] = response.StatusCode
	if response.StatusCode == 401 || response.StatusCode == 403 {
		result["status"] = "authorization_rejected"
		if session != "" {
			result["status"] = "charity_key_rejected"
		}
		return result
	}
	if response.StatusCode != 200 {
		return result
	}
	body, err := io.ReadAll(io.LimitReader(response.Body, maxFrame+1))
	result["durationMs"] = time.Since(started).Milliseconds()
	result["status"] = "invalid_response"
	if err != nil || len(body) > maxFrame {
		return result
	}
	var catalog map[string]json.RawMessage
	if json.Unmarshal(body, &catalog) != nil || catalog == nil {
		return result
	}
	var models []json.RawMessage
	if data, ok := catalog["data"]; !ok || string(data) == "null" || json.Unmarshal(data, &models) != nil {
		return result
	}
	result["status"] = "reachable"
	return result
}
