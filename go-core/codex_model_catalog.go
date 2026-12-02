package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"time"
)

const codexCatalogQuery = "format=codex"

func codexModelEntry(id, display string, priority int, context int64) map[string]any {
	if display == "" {
		display = id
	}
	entry := map[string]any{
		"slug": id, "display_name": display, "base_instructions": codexExtendedBaseInstructions,
		"description": nil, "upgrade": nil, "default_verbosity": nil, "apply_patch_tool_type": nil,
		"supported_reasoning_levels": []map[string]string{}, "shell_type": "unified_exec",
		"visibility": "list", "supported_in_api": true, "priority": priority,
		"support_verbosity": false, "truncation_policy": map[string]any{"mode": "bytes", "limit": 10000},
		"experimental_supported_tools": []string{}, "input_modalities": []string{"text"},
	}
	if context > 0 {
		entry["context_window"] = context
	}
	return entry
}

type codexCatalogCapture struct {
	*httptest.ResponseRecorder
	overflow bool
}

func (c *codexCatalogCapture) Write(data []byte) (int, error) {
	if c.overflow || len(data) > maxFrame-c.Body.Len() {
		c.overflow = true
		return len(data), nil
	}
	return c.ResponseRecorder.Write(data)
}

func (c *codexCatalogCapture) WriteString(data string) (int, error) {
	return c.Write([]byte(data))
}

func serveLocalCodexCatalog(w http.ResponseWriter, r *http.Request, next http.Handler) {
	w.Header().Set("Cache-Control", "no-store")
	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()
	request := r.Clone(ctx)
	request.URL.RawQuery, request.URL.ForceQuery = "", false
	capture := &codexCatalogCapture{ResponseRecorder: httptest.NewRecorder()}
	next.ServeHTTP(capture, request)
	if capture.overflow {
		http.Error(w, "Model catalog exceeds byte limit", http.StatusBadGateway)
		return
	}
	if capture.Code != http.StatusOK {
		for _, key := range []string{"Content-Type", "Retry-After", "WWW-Authenticate"} {
			if value := capture.Header().Get(key); value != "" {
				w.Header().Set(key, value)
			}
		}
		w.WriteHeader(capture.Code)
		_, _ = capture.Body.WriteTo(w)
		return
	}
	var listing struct {
		Data []struct {
			ID            string `json:"id"`
			Name          string `json:"name"`
			Type          string `json:"model_type"`
			HostedType    string `json:"modelType"`
			ContextLength int64  `json:"context_length"`
			ContextWindow int64  `json:"context_window"`
		} `json:"data"`
	}
	if json.Unmarshal(capture.Body.Bytes(), &listing) != nil || listing.Data == nil {
		http.Error(w, "Invalid model catalog", http.StatusBadGateway)
		return
	}
	models := make([]map[string]any, 0, len(listing.Data))
	for _, model := range listing.Data {
		kind := model.Type
		if kind == "" {
			kind = model.HostedType
		}
		if model.ID == "" || (kind != "" && kind != "llm") {
			continue
		}
		window := model.ContextWindow
		if window <= 0 {
			window = model.ContextLength
		}
		models = append(models, codexModelEntry(model.ID, model.Name, len(models), window))
	}
	writeCodexCatalog(w, models)
}

func writeCodexCatalog(w http.ResponseWriter, models []map[string]any) {
	if len(models) > codexCatalogMaxBytes/len(codexExtendedBaseInstructions) {
		http.Error(w, "Codex model catalog exceeds byte limit", http.StatusBadGateway)
		return
	}
	body, err := json.Marshal(map[string]any{"models": models})
	if err != nil || len(body) > codexCatalogMaxBytes {
		http.Error(w, "Codex model catalog exceeds byte limit", http.StatusBadGateway)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	_, _ = w.Write(body)
}
