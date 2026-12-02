package rpc

import (
	"net/http"
	"testing"
)

func TestGeminiRPCAllowsOnlyValidatedOperations(t *testing.T) {
	for _, test := range []struct {
		head Head
		want bool
	}{
		{Head{Method: http.MethodGet, Path: "/v1beta/models", RawQuery: "pageSize=10"}, true},
		{Head{Method: http.MethodGet, Path: "/v1beta/models/gpt-test"}, true},
		{Head{Method: http.MethodGet, Path: "/v1beta/models/gpt-test", ContentLength: 1}, false},
		{Head{Method: http.MethodPost, Path: "/v1beta/models/gpt-test:generateContent"}, true},
		{Head{Method: http.MethodPost, Path: "/v1beta/models/gpt-test:streamGenerateContent", RawQuery: "alt=sse"}, true},
		{Head{Method: http.MethodPost, Path: "/v1beta/models/gpt-test:streamGenerateContent", RawQuery: "alt=sse&key=none"}, false},
		{Head{Method: http.MethodPost, Path: "/v1beta/models/gpt-test:countTokens"}, false},
		{Head{Method: http.MethodPost, Path: "/v1beta/models/vendor%2Fmodel:generateContent"}, false},
	} {
		if got := permitted(test.head); got != test.want {
			t.Errorf("%s %s?%s permitted=%v, want %v", test.head.Method, test.head.Path, test.head.RawQuery, got, test.want)
		}
	}
}
