package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestSeedreamAdmissionNormalizesSubmittedDimensions(t *testing.T) {
	const png = "data:image/png;base64,iVBORw0KGgo="
	tests := []struct {
		name       string
		input      map[string]any
		resolution string
		refs       int
		layers     bool
	}{
		{"default", map[string]any{"stream": true}, "1k", 0, false},
		{"aspect ratio", map[string]any{"size": "16:9", "resolution": "1.5K"}, "1.5k", 0, false},
		{"pixel dimensions", map[string]any{"size": "1920x1600"}, "2k", 0, false},
		{"layered reference", map[string]any{"size": "2K", "images": []any{map[string]any{"image_url": png}}, "layer_decomposition": true}, "2k", 1, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fields, err := seedreamPayload(tt.input)
			if err != nil || fields["imageResolution"] != tt.resolution || fields["imageReferenceCount"] != tt.refs || fields["imageLayers"] != tt.layers {
				t.Fatalf("admission fields = %#v, %v", fields, err)
			}
			if _, exists := tt.input["stream"]; exists {
				t.Fatal("async task retained stream option")
			}
			if tt.refs > 0 && !reflect.DeepEqual(tt.input["images"], []string{png}) {
				t.Fatalf("image references = %#v", tt.input["images"])
			}
		})
	}
}

func TestImageAdmissionRejectsUnsupportedInput(t *testing.T) {
	tests := []struct {
		name  string
		input map[string]any
	}{
		{"unrecognized field", map[string]any{"unrecognized": 1}},
		{"multiple outputs", map[string]any{"n": float64(2)}},
		{"non-text size", map[string]any{"size": 1024}},
		{"non-text resolution", map[string]any{"resolution": 1024}},
		{"conflicting dimensions", map[string]any{"size": "1K", "resolution": "2K"}},
		{"unsupported size", map[string]any{"size": "panoramic"}},
		{"unsupported resolution", map[string]any{"resolution": "8K"}},
		{"missing image list", map[string]any{"images": "single"}},
		{"unrecognized image data", map[string]any{"images": []any{"not-image-data"}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := seedreamPayload(tt.input); err == nil {
				t.Fatal("Seedream accepted unsupported input")
			}
			if _, err := resolutionImagePayload(tt.input, "gemini-3-pro-image-preview"); err == nil {
				t.Fatal("Google accepted unsupported input")
			}
		})
	}
	for _, input := range []map[string]any{
		{"size": "120x120"},
		{"size": "2048x2048", "resolution": "2K"},
		{"layer_decomposition": true},
		{"layer_decomposition": "true"},
	} {
		if _, err := seedreamPayload(input); err == nil {
			t.Fatalf("Seedream accepted unsupported dimensions or layers: %#v", input)
		}
	}
}

func TestGoogleImageDefaultsAndAspectRatio(t *testing.T) {
	for _, size := range []string{"", "9:16", "1024x1024", "2048x2048"} {
		t.Run(size, func(t *testing.T) {
			input := map[string]any{"size": size, "response_format": "url", "stream": false}
			res, err := resolutionImagePayload(input, "gemini-3-pro-image-preview")
			wantSize, wantResolution := size, "1k"
			switch size {
			case "":
				wantSize = "auto"
			case "1024x1024":
				wantSize = "1:1"
			case "2048x2048":
				wantSize, wantResolution = "1:1", "2k"
			}
			if err != nil || res != wantResolution || input["size"] != wantSize ||
				input["resolution"] != strings.ToUpper(wantResolution) || input["n"] != float64(1) {
				t.Fatalf("%s: %s, %#v, %v", size, res, input, err)
			}
			if input["response_format"] != nil || input["stream"] != nil {
				t.Fatalf("retained unsupported output options: %#v", input)
			}
		})
	}
}

func TestSeedreamProviderTaskOutcomes(t *testing.T) {
	tests := []struct {
		name       string
		submit     string
		submitCode int
		content    string
		resultCode int
		wantStatus int
		wantError  string
	}{
		{"provider rejected submission", "unavailable", 503, "", 0, 0, "Image provider unavailable"},
		{"invalid task receipt", `{}`, 200, "", 0, 0, "Invalid image task receipt"},
		{"provider task failed", `{"id":"task-1","status":"failed"}`, 200, "", 0, 502, ""},
		{"provider content unavailable", `{"id":"task-1","status":"completed"}`, 200, "unavailable", 503, 0, "Image provider unavailable"},
		{"provider content unrecognized", `{"id":"task-1","status":"completed"}`, 200, `{"data":[]}`, 200, 0, "Invalid image result"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch {
				case r.Method == http.MethodPost && r.URL.Path == "/v1/images/tasks":
					w.WriteHeader(tt.submitCode)
					io.WriteString(w, tt.submit)
				case tt.resultCode != 0 && r.Method == http.MethodGet && r.URL.Path == "/v1/images/tasks/task-1/content":
					w.WriteHeader(tt.resultCode)
					io.WriteString(w, tt.content)
				default:
					t.Errorf("unexpected provider request %s %s", r.Method, r.URL.Path)
					http.NotFound(w, r)
				}
			}))
			t.Cleanup(server.Close)

			req, err := http.NewRequest(http.MethodPost, server.URL+"/v1/images/edits", strings.NewReader("{}"))
			if err != nil {
				t.Fatal(err)
			}
			var bill seedreamBill
			response, err := seedreamResponse(t.Context(), server.Client(), req, "fixture", false, &bill)
			if response != nil {
				defer response.Body.Close()
			}
			if tt.wantError != "" {
				if response != nil || err == nil || err.Error() != tt.wantError {
					t.Fatalf("got response %v and %v, want %q", response, err, tt.wantError)
				}
				return
			}
			if err != nil || response == nil || response.StatusCode != tt.wantStatus || bill.Settled {
				t.Fatalf("got response %v, bill %+v, error %v", response, bill, err)
			}
		})
	}
}

func TestSeedreamPollsUntilTaskCompletes(t *testing.T) {
	transport := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer fixture" {
			t.Error("provider received unexpected authorization")
		}
		switch r.Method + " " + r.URL.Path {
		case "POST /v1/images/tasks":
			io.WriteString(w, `{"id":"task-1","status":"processing"}`)
		case "GET /v1/images/tasks/task-1":
			io.WriteString(w, `{"id":"task-1","status":"completed","billing":{"settled":true,"cost_usd":0.005}}`)
		case "GET /v1/images/tasks/task-1/content":
			io.WriteString(w, `{"data":[{"url":"https://example.org/image.png"}]}`)
		default:
			t.Errorf("unexpected provider request %s %s", r.Method, r.URL.Path)
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(transport.Close)
	req, err := http.NewRequest(http.MethodPost, transport.URL+"/v1/images/generations", strings.NewReader("{}"))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer fixture")
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	var bill seedreamBill
	response, err := seedreamResponse(ctx, transport.Client(), req, "fixture", false, &bill)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	var result struct {
		Data []struct{ URL string } `json:"data"`
	}
	if response.StatusCode != http.StatusOK || json.NewDecoder(response.Body).Decode(&result) != nil ||
		len(result.Data) != 1 || result.Data[0].URL != "https://example.org/image.png" ||
		bill.ID != "task-1" || !bill.Settled || bill.Cost.String() != "0.005" {
		t.Fatalf("unexpected result %+v and bill %+v", result, bill)
	}
}

func TestSeedreamStopsPendingTaskWhenCallerCancels(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, `{"task_id":"task-1","status":"processing"}`)
	}))
	t.Cleanup(server.Close)
	req, err := http.NewRequest(http.MethodPost, server.URL+"/v1/images/generations", strings.NewReader("{}"))
	if err != nil {
		t.Fatal(err)
	}
	client := server.Client()
	base := client.Transport
	client.Transport = seedreamTestTransport(func(r *http.Request) (*http.Response, error) {
		res, err := base.RoundTrip(r)
		if err == nil {
			// Buffer the provider receipt before simulating a disconnected caller.
			data, readErr := io.ReadAll(res.Body)
			res.Body.Close()
			if readErr != nil {
				return nil, readErr
			}
			res.Body = io.NopCloser(strings.NewReader(string(data)))
			cancel()
		}
		return res, err
	})
	var bill seedreamBill
	response, err := seedreamResponse(ctx, client, req, "fixture", false, &bill)
	if response != nil || !errors.Is(err, context.Canceled) || bill.ID != "task-1" || bill.Settled {
		t.Fatalf("got response %v, bill %+v, error %v", response, bill, err)
	}
}

type seedreamTestTransport func(*http.Request) (*http.Response, error)

func (f seedreamTestTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestSeedreamPollingKeepsBillingWithItsSubmittedTask(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method + " " + r.URL.Path {
		case "POST /v1/images/tasks":
			io.WriteString(w, `{"task_id":"task-1","status":"processing"}`)
		case "GET /v1/images/tasks/task-1":
			io.WriteString(w, `{"task_id":"task-2","status":"completed","billing":{"settled":true,"cost_usd":0.006}}`)
		default:
			t.Errorf("unexpected provider request %s %s", r.Method, r.URL.Path)
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(server.Close)

	req, err := http.NewRequest(http.MethodPost, server.URL+"/v1/images/generations", strings.NewReader("{}"))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	var bill seedreamBill
	response, err := seedreamResponse(ctx, server.Client(), req, "fixture", false, &bill)
	if response != nil {
		response.Body.Close()
	}
	if err == nil || response != nil || bill.ID != "task-1" || bill.Settled || bill.Cost != "" {
		t.Fatalf("got response %v, bill %+v, error %v", response, bill, err)
	}
}
