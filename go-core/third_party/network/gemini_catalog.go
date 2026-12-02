package network

import (
	"encoding/base64"
	"encoding/json"
	"net/http"
	"sort"
)

type GeminiCatalogModel struct {
	ID            string `json:"id"`
	CallableID    string `json:"callableId"`
	Name          string `json:"name"`
	ModelType     string `json:"modelType"`
	InferencePath string `json:"inferencePath"`
}

func GeminiUpstreamProtocol(path, modelType string) string {
	switch path {
	case GeminiModelsPath, "/v1/chat/completions", "/v1/responses", "/v1/messages":
		switch modelType {
		case "llm", "recommendation", "predictive", "world", "other":
			return path
		}
	case "":
		if modelType == "llm" {
			return "/v1/chat/completions"
		}
	}
	return ""
}

type geminiModelEntry struct {
	Name                       string   `json:"name"`
	DisplayName                string   `json:"displayName"`
	SupportedGenerationMethods []string `json:"supportedGenerationMethods"`
}

// WriteGeminiCatalog projects already-authorized rows to the Gemini public schema.
func WriteGeminiCatalog(w http.ResponseWriter, request GeminiRequest, models []GeminiCatalogModel) {
	entries := make([]geminiModelEntry, 0, len(models))
	for _, model := range models {
		if GeminiUpstreamProtocol(model.InferencePath, model.ModelType) == "" {
			continue
		}
		id := model.CallableID
		if !ValidGeminiModelID(id) {
			id = model.ID
		}
		if !ValidGeminiModelID(id) {
			continue
		}
		displayName := model.Name
		if displayName == "" {
			displayName = id
		}
		entries = append(entries, geminiModelEntry{
			Name: "models/" + id, DisplayName: displayName,
			SupportedGenerationMethods: []string{"generateContent", "streamGenerateContent"},
		})
	}
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Content-Type", "application/json")
	if request.Operation == GeminiGetModel {
		for _, entry := range entries {
			if entry.Name == "models/"+request.Model {
				_ = json.NewEncoder(w).Encode(entry)
				return
			}
		}
		WriteGeminiError(w, http.StatusNotFound, "Model not found")
		return
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].Name < entries[j].Name })
	if request.PageToken != "" {
		lastName, err := base64.RawURLEncoding.DecodeString(request.PageToken)
		start := sort.Search(len(entries), func(i int) bool { return entries[i].Name >= string(lastName) })
		if err != nil || start == len(entries) || entries[start].Name != string(lastName) {
			WriteGeminiError(w, http.StatusBadRequest, "Invalid page token")
			return
		}
		entries = entries[start+1:]
	}
	pageSize := request.PageSize
	if pageSize <= 0 {
		pageSize = 50
	}
	reply := struct {
		Models        []geminiModelEntry `json:"models"`
		NextPageToken string             `json:"nextPageToken,omitempty"`
	}{Models: entries}
	if len(entries) > pageSize {
		reply.NextPageToken = base64.RawURLEncoding.EncodeToString([]byte(entries[pageSize-1].Name))
		reply.Models = entries[:pageSize]
	}
	_ = json.NewEncoder(w).Encode(reply)
}

func GeminiErrorStatus(code int) string {
	switch code {
	case http.StatusBadRequest, http.StatusUnsupportedMediaType:
		return "INVALID_ARGUMENT"
	case http.StatusMethodNotAllowed:
		return "UNIMPLEMENTED"
	case http.StatusUnprocessableEntity:
		return "FAILED_PRECONDITION"
	case http.StatusUnauthorized:
		return "UNAUTHENTICATED"
	case http.StatusForbidden:
		return "PERMISSION_DENIED"
	case http.StatusNotFound:
		return "NOT_FOUND"
	case http.StatusConflict:
		return "ABORTED"
	case http.StatusPaymentRequired, http.StatusRequestEntityTooLarge, http.StatusTooManyRequests:
		return "RESOURCE_EXHAUSTED"
	case http.StatusBadGateway, http.StatusServiceUnavailable:
		return "UNAVAILABLE"
	case http.StatusGatewayTimeout:
		return "DEADLINE_EXCEEDED"
	default:
		return "INTERNAL"
	}
}

func WriteGeminiError(w http.ResponseWriter, code int, message string) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"error": map[string]any{"code": code, "status": GeminiErrorStatus(code), "message": message},
	})
}
