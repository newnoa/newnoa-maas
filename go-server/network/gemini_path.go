package network

import (
	"errors"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
)

const GeminiModelsPath = "/v1beta/models"

type GeminiOperation uint8

const (
	GeminiListModels GeminiOperation = iota + 1
	GeminiGetModel
	GeminiGenerateContent
	GeminiStreamGenerateContent
)

type GeminiRequest struct {
	Operation GeminiOperation
	Model     string
	PageSize  int
	PageToken string
}

func (r GeminiRequest) IsInference() bool {
	return r.Operation == GeminiGenerateContent || r.Operation == GeminiStreamGenerateContent
}

// GeminiGenerateTarget builds the wire path from the API-authorized model name.
func GeminiGenerateTarget(model string, stream bool) (*url.URL, bool) {
	model = strings.TrimPrefix(model, "models/")
	if !ValidGeminiModelID(model) {
		return nil, false
	}
	target := &url.URL{Path: GeminiModelsPath + "/" + model + ":generateContent"}
	if stream {
		target.Path = GeminiModelsPath + "/" + model + ":streamGenerateContent"
		target.RawQuery = "alt=sse"
	}
	return target, true
}

func GeminiUpstreamURL(endpoint string, target *url.URL) (string, error) {
	base, err := url.Parse(endpoint)
	if err != nil || base.Host == "" || base.User != nil || base.RawQuery != "" || base.ForceQuery ||
		base.Fragment != "" || base.RawPath != "" || base.Scheme != "https" && base.Scheme != "http" {
		return "", errors.New("invalid Gemini upstream endpoint")
	}
	path := strings.TrimRight(base.Path, "/")
	for _, suffix := range []string{GeminiModelsPath, "/v1beta", "/v1"} {
		if strings.HasSuffix(path, suffix) {
			path = strings.TrimSuffix(path, suffix)
			break
		}
	}
	base.Path, base.RawQuery = path+target.Path, target.RawQuery
	return base.String(), nil
}

var geminiModelID = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$`)
var geminiPageToken = regexp.MustCompile(`^[A-Za-z0-9_-]{1,256}$`)

// ValidGeminiModelID checks that an ID fits in a single canonical model path segment.
func ValidGeminiModelID(id string) bool { return geminiModelID.MatchString(id) }

// ParseGeminiRequest accepts only the model endpoints and query forms that NEWNOA serves.
func ParseGeminiRequest(method string, target *url.URL) (GeminiRequest, bool) {
	var none GeminiRequest
	if target == nil || target.RawPath != "" || target.ForceQuery || len(target.RawQuery) > 1024 {
		return none, false
	}
	if target.Path == GeminiModelsPath && method == http.MethodGet {
		return geminiModelList(target.RawQuery)
	}
	resource, ok := strings.CutPrefix(target.Path, GeminiModelsPath+"/")
	if !ok {
		return none, false
	}
	model, action, hasAction := strings.Cut(resource, ":")
	if !ValidGeminiModelID(model) {
		return none, false
	}
	switch {
	case method == http.MethodGet && !hasAction && target.RawQuery == "":
		return GeminiRequest{Operation: GeminiGetModel, Model: model}, true
	case method == http.MethodPost && action == "generateContent" && target.RawQuery == "":
		return GeminiRequest{Operation: GeminiGenerateContent, Model: model}, true
	case method == http.MethodPost && action == "streamGenerateContent" && target.RawQuery == "alt=sse":
		return GeminiRequest{Operation: GeminiStreamGenerateContent, Model: model}, true
	default:
		return none, false
	}
}

func geminiModelList(rawQuery string) (GeminiRequest, bool) {
	values, err := url.ParseQuery(rawQuery)
	if err != nil {
		return GeminiRequest{}, false
	}
	request := GeminiRequest{Operation: GeminiListModels}
	for key, value := range values {
		if len(value) != 1 {
			return GeminiRequest{}, false
		}
		switch key {
		case "pageSize":
			request.PageSize, err = strconv.Atoi(value[0])
			if err != nil || request.PageSize < 1 || request.PageSize > 1000 {
				return GeminiRequest{}, false
			}
		case "pageToken":
			if !geminiPageToken.MatchString(value[0]) {
				return GeminiRequest{}, false
			}
			request.PageToken = value[0]
		default:
			return GeminiRequest{}, false
		}
	}
	return request, true
}
