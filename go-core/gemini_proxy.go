package main

import (
	"errors"
	"net/http"
	"strings"
)

func geminiCallerAuthorization(header http.Header) (string, error) {
	values := header.Values("X-Goog-Api-Key")
	legacy := len(header.Values("Authorization")) + len(header.Values("X-Api-Key")) + len(header.Values("api-key"))
	if len(values)+legacy > 1 {
		return "", errors.New("Conflicting authentication headers")
	}
	if len(values) == 0 {
		return proxyAuthorization(header)
	}
	if values[0] == "" || strings.ContainsAny(values[0], " ,\t\r\n") {
		return "", nil
	}
	return "Bearer " + values[0], nil
}
