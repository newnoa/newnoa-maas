package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"time"

	peernet "github.com/newnoa/newnoa-maas/go-server/network"
	"github.com/newnoa/newnoa-maas/go-server/network/geminiprotocol"
)

type hostedGeminiRoute struct {
	protocol, model      string
	revision             int64
	images, audio, video bool
}

func (m hostedModel) geminiRoute() hostedGeminiRoute {
	return hostedGeminiRoute{
		protocol: peernet.GeminiUpstreamProtocol(m.InferencePath, m.ModelType),
		model:    m.Model, revision: m.Revision, images: m.SupportsImages, audio: m.SupportsAudio, video: m.SupportsVideo,
	}
}

func (route hostedGeminiRoute) prepare(request peernet.GeminiRequest, raw []byte) ([]byte, error) {
	var object map[string]json.RawMessage
	if json.Unmarshal(raw, &object) != nil || object == nil {
		return nil, errors.New("Invalid Gemini request")
	}
	if _, present := object["model"]; present {
		return nil, errors.New("Model must be supplied in the Gemini request path")
	}
	if err := peernet.ValidateGeminiMedia(raw, route.images, route.audio, route.video); err != nil {
		return nil, err
	}
	if route.protocol == peernet.GeminiModelsPath {
		return raw, nil
	}
	return geminiprotocol.PrepareRequest(raw, route.protocol, request.Model, route.model,
		request.Operation == peernet.GeminiStreamGenerateContent)
}

func hostedGeminiRejection(err error) int {
	var local *hostedControlHTTPError
	var public *publicControlHTTPError
	status := 0
	if errors.As(err, &local) {
		status = local.status
	} else if errors.As(err, &public) {
		status = public.status
	}
	if status >= 400 && status < 500 {
		return status
	}
	return 0
}

func writeHostedGeminiDiscoveryError(w http.ResponseWriter, err error) {
	if status := hostedGeminiRejection(err); status != 0 {
		peernet.WriteGeminiError(w, status, http.StatusText(status))
		return
	}
	peernet.WriteGeminiError(w, http.StatusBadGateway, "Hosted model authorization unavailable")
}

func serveHostedGeminiCatalog(w http.ResponseWriter, r *http.Request, catalog peernet.GeminiRequest, hosted []hostedModel, gateway http.Handler) {
	rows := make([]peernet.GeminiCatalogModel, 0, len(hosted))
	seen := make(map[string]bool, len(hosted))
	for _, model := range hosted {
		protocol := model.geminiRoute().protocol
		if protocol == "" || !nodePattern.MatchString(model.ID) || seen[model.ID] {
			continue
		}
		rows = append(rows, peernet.GeminiCatalogModel{ID: model.ID, Name: model.Name, ModelType: model.ModelType, InferencePath: protocol})
		seen[model.ID] = true
	}
	if len(rows) == 0 || catalog.Operation == peernet.GeminiGetModel && !seen[catalog.Model] {
		gateway.ServeHTTP(w, r)
		return
	}
	if catalog.Operation == peernet.GeminiListModels {
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		for _, row := range hostedGeminiGatewayCatalog(r.WithContext(ctx), gateway) {
			if !seen[row.ID] {
				rows = append(rows, row)
				seen[row.ID] = true
			}
		}
	}
	peernet.WriteGeminiCatalog(w, catalog, rows)
}

func hostedGeminiGatewayCatalog(r *http.Request, gateway http.Handler) []peernet.GeminiCatalogModel {
	cursor := ""
	cursors := make(map[string]bool)
	rows := make([]peernet.GeminiCatalogModel, 0)
	for r.Context().Err() == nil {
		query := url.Values{"pageSize": {"1000"}}
		if cursor != "" {
			query.Set("pageToken", cursor)
		}
		request := r.Clone(r.Context())
		request.URL.Path = peernet.GeminiModelsPath
		request.URL.RawQuery = query.Encode()
		request.RequestURI = request.URL.RequestURI()
		response := httptest.NewRecorder()
		gateway.ServeHTTP(response, request)
		var page struct {
			Models []struct {
				Name        string `json:"name"`
				DisplayName string `json:"displayName"`
			} `json:"models"`
			Next string `json:"nextPageToken"`
		}
		if response.Code != http.StatusOK || response.Body.Len() > historyBodyLimit ||
			json.Unmarshal(response.Body.Bytes(), &page) != nil || page.Models == nil || len(page.Models) > 1000 {
			return nil
		}
		for _, model := range page.Models {
			id, ok := strings.CutPrefix(model.Name, "models/")
			if !ok || !peernet.ValidGeminiModelID(id) {
				return nil
			}
			rows = append(rows, peernet.GeminiCatalogModel{ID: id, Name: model.DisplayName, ModelType: "llm", InferencePath: geminiprotocol.ChatCompletions})
		}
		if page.Next == "" {
			return rows
		}
		if len(page.Models) == 0 || cursors[page.Next] {
			return nil
		}
		cursors[page.Next] = true
		cursor = page.Next
	}
	return nil
}
