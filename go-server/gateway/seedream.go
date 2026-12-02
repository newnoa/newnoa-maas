package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/newnoa/newnoa-maas/go-server/network/metering"
)

var seedreamPixels = regexp.MustCompile(`^([0-9]{2,5})[xX]([0-9]{2,5})$`)

// Compute admission dimensions from exactly the payload submitted by the gateway.
func seedreamPayload(input map[string]any) (map[string]any, error) {
	bad := errors.New("Invalid Seedream image parameters")
	for k := range input {
		switch k {
		case "model", "prompt", "size", "resolution", "n", "output_format", "response_format", "background", "watermark", "images", "layer_decomposition", "stream":
		default:
			return nil, bad
		}
	}
	if n, ok := input["n"]; ok && n != float64(1) {
		return nil, bad
	}
	resolution, ok := input["resolution"].(string)
	if input["resolution"] != nil && !ok {
		return nil, bad
	}
	resolution = strings.ToLower(resolution)
	size, ok := input["size"].(string)
	if input["size"] != nil && !ok {
		return nil, bad
	}
	size = strings.ToLower(size)
	switch size {
	case "1k", "1.5k", "2k":
		if resolution != "" && resolution != size {
			return nil, bad
		}
		resolution = size
	case "", "auto", "1:1", "2:1", "1:2", "2:3", "3:2", "3:4", "4:3", "9:16", "16:9", "21:9":
	default:
		m := seedreamPixels.FindStringSubmatch(size)
		if m == nil {
			return nil, bad
		}
		w, _ := strconv.Atoi(m[1])
		h, _ := strconv.Atoi(m[2])
		pixels := w * h
		if pixels < 921600 || pixels > 4624220 || resolution != "" {
			return nil, bad
		}
		resolution = "1k"
		if pixels > 2610000 {
			resolution = "2k"
		}
	}
	if resolution == "" {
		resolution = "1k"
	}
	if resolution != "1k" && resolution != "1.5k" && resolution != "2k" {
		return nil, bad
	}
	refs, refsOK := imageTaskReferences(input, 10)
	if !refsOK {
		return nil, bad
	}
	layers, ok := input["layer_decomposition"].(bool)
	if input["layer_decomposition"] != nil && !ok || layers && len(refs) != 1 {
		return nil, bad
	}
	delete(input, "stream")
	return map[string]any{"imageResolution": resolution, "imageReferenceCount": len(refs), "imageLayers": layers}, nil
}

func imageTaskReferences(input map[string]any, limit int) ([]string, bool) {
	raw, present := input["images"]
	if !present {
		return nil, true
	}
	list, ok := raw.([]any)
	if !ok || len(list) > limit {
		return nil, false
	}
	refs := make([]string, 0, len(list))
	for _, item := range list {
		ref, _ := item.(string)
		if obj, ok := item.(map[string]any); ok && len(obj) == 1 {
			ref, _ = obj["image_url"].(string)
		}
		if !metering.ValidEditReference(ref) {
			return nil, false
		}
		refs = append(refs, ref)
	}
	input["images"] = refs
	return refs, true
}

type seedreamBill struct {
	ID      string
	Cost    json.Number `json:"cost_usd"`
	Settled bool        `json:"settled"`
}

func resolutionImagePayload(input map[string]any, model string) (string, error) {
	ext := model == "gpt-image-2.6-ext"
	bad := errors.New("Unsupported image resolution, aspect ratio, quality or output count")
	for key := range input {
		switch key {
		case "model", "prompt", "size", "resolution", "n", "images", "response_format", "stream":
		case "quality":
			quality, _ := input[key].(string)
			if !ext || quality != "auto" && quality != "low" && quality != "medium" && quality != "high" {
				return "", bad
			}
		default:
			return "", bad
		}
	}
	if n, present := input["n"]; present && n != float64(1) {
		return "", bad
	}
	referenceLimit := 10
	if ext {
		referenceLimit = 15
	}
	if _, ok := imageTaskReferences(input, referenceLimit); !ok {
		return "", errors.New("Invalid image references")
	}
	size, sizeOK := input["size"].(string)
	resolution, resolutionOK := input["resolution"].(string)
	if input["size"] != nil && !sizeOK || input["resolution"] != nil && !resolutionOK {
		return "", bad
	}
	size, resolution = strings.ToLower(size), strings.ToLower(resolution)
	var implied string
	switch size {
	case "1024x1024", "1k":
		implied = "1k"
	case "2048x2048", "2k":
		implied = "2k"
	case "4096x4096", "4k":
		implied = "4k"
	case "", "auto", "1:1", "2:3", "3:2", "3:4", "4:3", "4:5", "5:4", "9:16", "16:9", "21:9":
	case "2:1", "1:2", "3:1", "1:3", "9:21":
		if !ext {
			return "", bad
		}
	default:
		return "", bad
	}
	if implied != "" {
		if resolution != "" && resolution != implied {
			return "", bad
		}
		resolution, size = implied, "1:1"
	}
	if resolution == "" {
		resolution = "1k"
	}
	if resolution != "1k" && (!ext && model != "gemini-3-pro-image-preview" || resolution != "2k" && resolution != "4k") {
		return "", bad
	}
	if size == "" {
		size = "auto"
	}
	input["size"], input["resolution"], input["n"] = size, strings.ToUpper(resolution), float64(1)
	delete(input, "response_format")
	delete(input, "stream")
	return resolution, nil
}

func seedreamResponse(ctx context.Context, client *http.Client, up *http.Request, requestID string, layers bool, bill *seedreamBill) (*http.Response, error) {
	root := strings.TrimSuffix(strings.TrimSuffix(up.URL.Path, "/images/generations"), "/images/edits") + "/images/tasks"
	submit := up.Clone(ctx)
	submit.URL.Path = root
	submit.URL.RawPath = ""
	submit.Header.Set("Idempotency-Key", requestID)
	res, err := client.Do(submit)
	if err != nil {
		return nil, err
	}
	type task struct {
		Billing seedreamBill `json:"billing"`
		ID      string       `json:"id"`
		TaskID  string       `json:"task_id"`
		Status  string       `json:"status"`
	}
	read := func(r *http.Response) (task, error) {
		defer r.Body.Close()
		var t task
		err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&t)
		return t, err
	}
	if res.StatusCode/100 != 2 {
		return nil, seedreamFailure(res)
	}
	t, err := read(res)
	if t.TaskID == "" {
		t.TaskID = t.ID
	}
	if err != nil || !upstreamVideoID.MatchString(t.TaskID) {
		return nil, errors.New("Invalid image task receipt")
	}
	bill.ID = t.TaskID
	endpoint := *submit.URL
	endpoint.Path = root + "/" + t.TaskID
	get := func() (*http.Response, error) {
		req, e := http.NewRequestWithContext(ctx, "GET", endpoint.String(), nil)
		if e != nil {
			return nil, e
		}
		req.Header.Set("Authorization", up.Header.Get("Authorization"))
		return client.Do(req)
	}
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()
	for {
		switch strings.ToLower(t.Status) {
		case "completed", "succeeded", "success":
			bill.Cost = t.Billing.Cost
			bill.Settled = t.Billing.Settled
			endpoint.Path += "/content"
			result, e := get()
			if e != nil {
				return nil, e
			}
			if result.StatusCode/100 != 2 {
				return nil, seedreamFailure(result)
			}
			// Only standard image items may cross the platform result-hosting boundary.
			defer result.Body.Close()
			data, e := io.ReadAll(io.LimitReader(result.Body, maxImageResponse+1))
			if e != nil || len(data) > maxImageResponse {
				return nil, errors.New("Invalid image result")
			}
			var content struct {
				Data []struct {
					URL    string `json:"url,omitempty"`
					Base64 string `json:"b64_json,omitempty"`
				} `json:"data"`
			}
			if json.Unmarshal(data, &content) != nil || len(content.Data) == 0 || len(content.Data) > 17 || (!layers && len(content.Data) != 1) {
				return nil, errors.New("Invalid image result")
			}
			cleaned, e := json.Marshal(content)
			if e != nil {
				return nil, e
			}
			return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": []string{"application/json"}}, Body: io.NopCloser(bytes.NewReader(cleaned))}, nil
		case "failed", "failure", "canceled", "cancelled":
			return &http.Response{StatusCode: 502, Header: http.Header{"Content-Type": []string{"application/json"}}, Body: io.NopCloser(strings.NewReader(`{"error":{"message":"Image generation failed"}}`))}, nil
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-ticker.C:
		}
		r, e := get()
		if e != nil {
			return nil, e
		}
		if r.StatusCode/100 != 2 {
			return nil, seedreamFailure(r)
		}
		t, e = read(r)
		if e != nil {
			return nil, e
		}
		if t.TaskID == "" {
			t.TaskID = t.ID
		}
		if t.TaskID != "" && t.TaskID != bill.ID {
			return nil, errors.New("Image provider task changed during polling")
		}
	}
}
func seedreamFailure(r *http.Response) error {
	r.Body.Close()
	return errors.New("Image provider unavailable")
}
