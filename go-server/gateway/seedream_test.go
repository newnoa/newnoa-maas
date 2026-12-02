package main

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestGoogleImagePayloadBindsSubmittedResolution(t *testing.T) {
	body := map[string]any{"size": "4096x4096", "n": float64(1), "prompt": "fixture"}
	resolution, err := resolutionImagePayload(body, "gemini-3-pro-image-preview")
	if err != nil || resolution != "4k" || body["resolution"] != "4K" || body["size"] != "1:1" {
		t.Fatalf("unexpected normalization: %v %v %v", body, resolution, err)
	}
	for _, body := range []map[string]any{
		{"resolution": "4K"},
		{"n": float64(2)},
		{"size": "1024x1024", "resolution": "2K"},
	} {
		if _, err := resolutionImagePayload(body, "gemini-3.1-flash-lite-image"); err == nil {
			t.Fatalf("accepted invalid Lite input: %v", body)
		}
	}
}

func TestExtImagePayloadBindsSubmittedResolutionAndQuality(t *testing.T) {
	body := map[string]any{"size": "9:21", "resolution": "4K", "quality": "high", "n": float64(1)}
	resolution, err := resolutionImagePayload(body, "gpt-image-2.6-ext")
	if err != nil || resolution != "4k" || body["resolution"] != "4K" || body["size"] != "9:21" || body["quality"] != "high" {
		t.Fatalf("unexpected normalization: %v %v %v", body, resolution, err)
	}
	for _, body := range []map[string]any{
		{"quality": "highest"},
		{"n": float64(2)},
		{"size": "2048x2048", "resolution": "4K"},
	} {
		if _, err := resolutionImagePayload(body, "gpt-image-2.6-ext"); err == nil {
			t.Fatalf("accepted invalid Ext input: %v", body)
		}
	}
}

func TestSeedreamContentCountAndReceipt(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/images/tasks":
			if r.Method != "POST" || r.Header.Get("Idempotency-Key") != "req" {
				t.Error("incorrect task submission")
			}
			io.WriteString(w, `{"task_id":"sample","status":"completed","billing":{"settled":true,"cost_usd":0.01234}}`)
		case "/v1/images/tasks/sample/content":
			io.WriteString(w, `{"provider":"private","data":[{"url":"https://example.org/first.png","secret":"private"},{"url":"https://example.org/second.png"}]}`)
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	for _, layers := range []bool{false, true} {
		req, _ := http.NewRequest("POST", server.URL+"/v1/images/generations", strings.NewReader("{}"))
		var bill seedreamBill
		response, err := seedreamResponse(context.Background(), server.Client(), req, "req", layers, &bill)
		if !layers {
			if err == nil {
				response.Body.Close()
				t.Fatal("ordinary request accepted two images")
			}
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		data, err := io.ReadAll(response.Body)
		response.Body.Close()
		if err != nil || strings.Contains(string(data), "private") || bill.ID != "sample" || !bill.Settled || bill.Cost.String() != "0.01234" {
			t.Fatal("invalid content or settlement receipt")
		}
	}
}
