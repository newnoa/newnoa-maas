package network

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestGeminiCatalogUsesProtocolAndAuthorizationRows(t *testing.T) {
	models := []GeminiCatalogModel{
		{ID: "id-a", CallableID: "gpt-test", Name: "GPT Test", ModelType: "llm", InferencePath: "/v1/responses"},
		{ID: "id-b", CallableID: "claude-test", Name: "Claude Test", ModelType: "llm", InferencePath: "/v1/messages"},
		{ID: "id-c", CallableID: "vendor/next", Name: "Native Test", ModelType: "llm", InferencePath: GeminiModelsPath},
		{ID: "id-d", CallableID: "image-test", Name: "Image Test", ModelType: "image", InferencePath: "/v1/images/generations"},
		{ID: "id-e", CallableID: "legacy-chat", Name: "Legacy Chat", ModelType: "llm"},
	}
	w := httptest.NewRecorder()
	WriteGeminiCatalog(w, GeminiRequest{Operation: GeminiListModels, PageSize: 2}, models)
	var page struct {
		Models        []map[string]any `json:"models"`
		NextPageToken string           `json:"nextPageToken"`
	}
	if w.Code != http.StatusOK || json.Unmarshal(w.Body.Bytes(), &page) != nil || len(page.Models) != 2 || page.NextPageToken == "" ||
		page.Models[0]["name"] != "models/claude-test" || page.Models[1]["name"] != "models/gpt-test" {
		t.Fatalf("unexpected first page: %d %s", w.Code, w.Body.String())
	}
	if _, leaked := page.Models[0]["inferencePath"]; leaked {
		t.Fatal("internal protocol leaked in catalog")
	}
	w = httptest.NewRecorder()
	WriteGeminiCatalog(w, GeminiRequest{Operation: GeminiListModels, PageSize: 2, PageToken: page.NextPageToken}, models)
	page = struct {
		Models        []map[string]any `json:"models"`
		NextPageToken string           `json:"nextPageToken"`
	}{}
	if w.Code != http.StatusOK || json.Unmarshal(w.Body.Bytes(), &page) != nil || len(page.Models) != 2 || page.NextPageToken != "" ||
		page.Models[0]["name"] != "models/id-c" || page.Models[1]["name"] != "models/legacy-chat" {
		t.Fatalf("unexpected second page: %d %s", w.Code, w.Body.String())
	}
	w = httptest.NewRecorder()
	WriteGeminiCatalog(w, GeminiRequest{Operation: GeminiGetModel, Model: "image-test"}, models)
	if w.Code != http.StatusNotFound {
		t.Fatalf("model that cannot generate content returned %d", w.Code)
	}
}
