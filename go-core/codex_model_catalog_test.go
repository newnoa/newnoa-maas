package main

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestLocalCodexCatalogFiltersAndMapsBackendModels(t *testing.T) {
	result := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodGet, "/v1/models?client_version=1", nil)
	serveLocalCodexCatalog(result, request, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.RawQuery != "" {
			t.Errorf("catalog backend received query %q", r.URL.RawQuery)
		}
		_, _ = io.WriteString(w, `{"data":[
			{"id":"text","name":"Text model","model_type":"llm","context_window":128000,"context_length":64000},
			{"id":"hosted","modelType":"llm","context_length":32768},
			{"id":"image","modelType":"image"},
			{"model_type":"llm"},
			{"id":"legacy"}
		]}`)
	}))
	if result.Code != http.StatusOK || result.Header().Get("Content-Type") != "application/json" {
		t.Fatalf("unexpected catalog response: %d %v", result.Code, result.Header())
	}
	var catalog struct {
		Models []struct {
			Slug        string `json:"slug"`
			DisplayName string `json:"display_name"`
			Priority    int    `json:"priority"`
			Context     *int64 `json:"context_window"`
		}
	}
	if err := json.Unmarshal(result.Body.Bytes(), &catalog); err != nil {
		t.Fatal(err)
	}
	wants := []struct {
		id, name string
		context  int64
	}{
		{"text", "Text model", 128000},
		{"hosted", "hosted", 32768},
		{"legacy", "legacy", 0},
	}
	if len(catalog.Models) != len(wants) {
		t.Fatalf("returned %d models, want %d", len(catalog.Models), len(wants))
	}
	for index, want := range wants {
		model := catalog.Models[index]
		if model.Slug != want.id || model.DisplayName != want.name || model.Priority != index {
			t.Errorf("model %d was %+v, want ID %q, name %q and matching priority", index, model, want.id, want.name)
		}
		if want.context == 0 {
			if model.Context != nil {
				t.Errorf("model %q received a context window absent from the backend", want.id)
			}
		} else if model.Context == nil || *model.Context != want.context {
			t.Errorf("model %q did not retain context window %d", want.id, want.context)
		}
	}
}

func TestWriteCodexCatalogRejectsExpansionBeyondLimit(t *testing.T) {
	result := httptest.NewRecorder()
	models := make([]map[string]any, codexCatalogMaxBytes/len(codexExtendedBaseInstructions)+1)
	writeCodexCatalog(result, models)
	if result.Code != http.StatusBadGateway || !strings.Contains(result.Body.String(), "exceeds byte limit") {
		t.Fatalf("oversized catalog response: %d %q", result.Code, result.Body.String())
	}
}

func TestLocalCodexCatalogPreservesRetryResponse(t *testing.T) {
	result := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodGet, "/v1/models?client_version=1", nil)
	serveLocalCodexCatalog(result, request, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.RawQuery != "" {
			t.Fatalf("catalog backend received query %q", r.URL.RawQuery)
		}
		w.Header().Set("Retry-After", "4")
		w.Header().Set("X-Internal-Details", "private")
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = io.WriteString(w, "busy")
	}))
	if result.Code != http.StatusTooManyRequests || result.Body.String() != "busy" || result.Header().Get("Retry-After") != "4" {
		t.Fatalf("unexpected retry response: %v, %q, %v", result.Code, result.Body.String(), result.Header())
	}
	if result.Header().Get("X-Internal-Details") != "" || result.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("unexpected response headers: %v", result.Header())
	}
}

func TestLocalCodexCatalogRejectsInvalidBackendResponse(t *testing.T) {
	for _, tc := range []struct{ name, body, message string }{
		{"invalid JSON", "{", "Invalid model catalog"},
		{"missing data", "{}", "Invalid model catalog"},
		{"oversize response", strings.Repeat("x", maxFrame+1), "Model catalog exceeds byte limit"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			result := httptest.NewRecorder()
			serveLocalCodexCatalog(result, httptest.NewRequest(http.MethodGet, "/v1/models", nil),
				http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, tc.body) }))
			if result.Code != http.StatusBadGateway || strings.TrimSpace(result.Body.String()) != tc.message {
				t.Fatalf("unexpected backend failure: %d, %.80q", result.Code, result.Body.String())
			}
		})
	}
}
