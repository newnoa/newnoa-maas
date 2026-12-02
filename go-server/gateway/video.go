package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log"
	"mime"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	peernet "github.com/newnoa/newnoa-maas/go-server/network"
)

type videoInput struct {
	Model      string `json:"model"`
	Prompt     string `json:"prompt"`
	Resolution string `json:"resolution"`
	Duration   int    `json:"duration"`
	Size       string `json:"size,omitempty"`
}

// A bounded, fixed-length output has a determinable maximum reservation.
func parseVideoInput(raw []byte) (videoInput, error) {
	var v videoInput
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&v); err != nil || dec.Decode(new(any)) != io.EOF {
		return v, errors.New("invalid video request fields")
	}
	if v.Model == "" || len(v.Model) > 200 || strings.TrimSpace(v.Prompt) == "" {
		return v, errors.New("model and prompt are required")
	}
	if v.Duration < 4 || v.Duration > 30 {
		return v, errors.New("duration must be 4 to 30 seconds")
	}
	switch v.Resolution {
	case "480p", "720p", "1080p", "4k":
	default:
		return v, errors.New("unsupported video resolution")
	}
	switch v.Size {
	case "", "adaptive", "21:9", "16:9", "4:3", "1:1", "3:4", "9:16":
	default:
		return v, errors.New("unsupported aspect ratio")
	}
	return v, nil
}

type videoJob struct {
	ID          string `json:"requestId"`
	Status      string `json:"status"`
	UpstreamID  string `json:"upstreamId"`
	Endpoint    string `json:"endpoint"`
	Key         string `json:"apiKey"`
	ReportToken string `json:"reportToken"`
	Resolution  string `json:"videoResolution"`
	Seconds     int    `json:"videoRequestedSeconds"`
}

var videoSeconds = regexp.MustCompile(`^[0-9]{1,3}(\.0{1,12})?$`)

var upstreamVideoID = regexp.MustCompile(`^[a-zA-Z0-9_-]{1,256}$`)

type providerVideo struct {
	ID         string          `json:"id"`
	Seconds    json.RawMessage `json:"seconds"`
	Duration   json.RawMessage `json:"duration"`
	Resolution string          `json:"resolution"`
	TaskID     string          `json:"task_id"`
	Status     string          `json:"status"`
	Billing    struct {
		Settled bool        `json:"settled"`
		Cost    json.Number `json:"cost_usd"`
	} `json:"billing"`
}

func videoState(w http.ResponseWriter, id, status string, code int) {
	status = publicMediaStatus(status)
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(map[string]string{"id": id, "task_id": id, "status": status, "object": "video"})
}

func publicMediaStatus(status string) string {
	switch status {
	case "submitted", "reserved", "queued":
		status = "queued"
	case "running", "executing", "unknown":
		status = "in_progress"
	case "succeeded", "completed":
		status = "completed"
	case "failed", "cancelled", "not_sent":
		status = "failed"
	default:
		status = "in_progress"
	}
	return status
}

func mediaDigest(path string, raw []byte) string {
	h := sha256.New()
	io.WriteString(h, "POST "+path+"\n")
	h.Write(raw)
	return hex.EncodeToString(h.Sum(nil))
}

func (g *gateway) submitMedia(w http.ResponseWriter, r *http.Request, secret string, raw []byte) {
	path := r.URL.Path
	var fields map[string]any
	var input any
	var modelName *string
	kind := "video"
	writeState := videoState
	if path == peernet.MusicPath {
		music, err := parseMusicInput(raw)
		if err != nil {
			fail(w, 400, err.Error())
			return
		}
		key := r.Header.Get("Idempotency-Key")
		if len(r.Header.Values("Idempotency-Key")) != 1 || strings.TrimSpace(key) == "" || len(key) > 128 {
			fail(w, 400, "One Idempotency-Key is required")
			return
		}
		modelName, input = &music.Model, &music
		kind = "music"
		fields = map[string]any{"musicOperation": music.Operation, "musicMaxMode": music.MaxMode}
		writeState = musicState
	} else {
		video, err := parseVideoInput(raw)
		if err != nil {
			fail(w, 400, err.Error())
			return
		}
		modelName, input = &video.Model, &video
		fields = map[string]any{"videoResolution": video.Resolution, "videoOutputSeconds": video.Duration, "videoHasReference": false}
	}
	ctx := r.Context()
	var err error
	var model struct {
		DeploymentID, Model, InferencePath string
		Revision                           int64
		History                            struct {
			Enabled bool
			KeyID   string `json:"keyId"`
		}
	}
	if err = g.control(ctx, "/authorize", map[string]any{"secret": secret, "model": *modelName, "gatewayId": g.id}, &model); err != nil {
		controlFailure(w, err)
		return
	}
	if model.InferencePath != path || model.Model == "" || model.DeploymentID == "" {
		fail(w, 400, kind+" model required")
		return
	}
	*modelName = model.Model
	encoded, err := json.Marshal(input)
	if err != nil {
		fail(w, 400, "Invalid media request")
		return
	}
	params := map[string]any{"secret": secret, "model": model.DeploymentID, "gatewayId": g.id, "inferencePath": path, "bodyDigest": mediaDigest(path, raw), "executionDigest": mediaDigest(path, encoded), "attemptId": uuid.NewString()}
	for k, v := range fields {
		params[k] = v
	}
	for k, v := range peernet.CallMetadata(r, nil) {
		params[k] = v
	}
	if key := r.Header.Get("Idempotency-Key"); key != "" {
		if len(key) > 128 {
			fail(w, 400, "Invalid idempotency key")
			return
		}
		params["idempotencyKey"] = key
	}
	var d dispatchResult
	if err = g.control(ctx, "/dispatches", params, &d); err != nil {
		g.compensateDispatchDelivery(ctx, params, err)
		controlFailure(w, err)
		return
	}
	if uuid.Validate(d.ID) != nil {
		fail(w, 502, "Invalid media admission")
		return
	}
	w.Header().Set("X-Request-Id", d.ID)
	w.Header().Set("X-Newnoa-Request", d.ID)
	w.Header().Set("X-Newnoa-Model-Type", kind)
	category := "video"
	if kind == "music" {
		category = "text"
	}
	w.Header().Set("X-Newnoa-Model-Category", category)
	if !d.Replayed && model.History.Enabled {
		var finish func()
		w, finish = g.captureCloudHistory(w, r, secret, model.History.KeyID, d.ID, raw)
		defer finish()
	}
	if d.Replayed {
		writeState(w, d.ID, d.Status, 200)
		return
	}
	if d.Permit == "" {
		fail(w, 502, "Invalid media permit")
		return
	}
	beforeConsume := true
	defer func() {
		if beforeConsume {
			finish, cancel := context.WithTimeout(context.WithoutCancel(ctx), 8*time.Second)
			defer cancel()
			g.finalize(finish, "/requests/"+d.ID+"/finalize", map[string]any{"gatewayId": g.id, "permit": d.Permit, "status": "cancelled", "executionClosed": true})
		}
	}()
	if err = g.waitForAdmission(ctx, &d); err != nil {
		controlFailure(w, err)
		return
	}
	if d.NodeID != nil || !d.PooledCredential || d.Key == "" || d.ModelType != kind || d.Model != model.Model || d.Revision != model.Revision || d.DeploymentID != model.DeploymentID {
		fail(w, 502, "Invalid media execution binding")
		return
	}
	staging, err := g.prepareVideoReceipt(d.ID)
	if err != nil {
		fail(w, 503, "Media receipt storage unavailable")
		return
	}
	keepStaging := false
	defer func() {
		staging.Close()
		if !keepStaging {
			os.Remove(staging.Name())
		}
	}()
	var consumed struct {
		Endpoint string `json:"endpoint"`
		Key      string `json:"apiKey"`
	}
	consumeErr := g.control(ctx, "/dispatches/"+d.ID+"/consume", map[string]any{"gatewayId": g.id, "permit": d.Permit}, &consumed)
	beforeConsume = false
	receipt := videoReceipt{Kind: kind, RequestID: d.ID, GatewayID: g.id, Permit: d.Permit, Status: "not_sent"}
	if consumeErr == nil {
		receipt.Status, receipt.UpstreamID = g.sendMedia(context.WithoutCancel(ctx), path, d.ID, consumed.Endpoint, consumed.Key, encoded)
	}
	durable := receipt.save(staging) == nil
	reportCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
	defer cancel()
	if err = g.deliverVideoReceipt(reportCtx, receipt); err != nil {
		if !durable {
			keepStaging = true
			log.Printf("video receipt storage and control delivery failed request=%s", d.ID)
			fail(w, 503, "Media outcome awaiting recovery")
			return
		}
		// The pending receipt will retry the same control-plane report after restart.
	} else if err := os.Remove(filepath.Join(g.videoReceipts, d.ID+".json")); err != nil && !errors.Is(err, os.ErrNotExist) {
		log.Printf("video receipt cleanup pending request=%s", d.ID)
	}
	if consumeErr != nil {
		controlFailure(w, consumeErr)
		return
	}
	if receipt.Status == "failed" {
		writeState(w, d.ID, receipt.Status, 502)
		return
	}
	writeState(w, d.ID, receipt.Status, http.StatusAccepted)
}

func (g *gateway) sendMedia(ctx context.Context, path, id, target, key string, encoded []byte) (string, string) {
	endpoint, err := upstreamURL(target, path)
	if err != nil || key == "" {
		return "failed", ""
	}
	// Once the permit is consumed, capture the provider acknowledgement even if the caller disconnects.
	submitCtx, done := context.WithTimeout(ctx, time.Minute)
	defer done()
	up, err := http.NewRequestWithContext(submitCtx, "POST", endpoint, bytes.NewReader(encoded))
	if err != nil {
		return "failed", ""
	}
	up.GetBody = nil // A missing provider response must never replay a paid submission.
	up.Header.Set("Content-Type", "application/json")
	up.Header.Set("Authorization", "Bearer "+key)
	up.Header.Set("Idempotency-Key", id)
	// Once submitted, a lost HTTP response cannot establish that the supplier rejected the task.
	status := "unknown"
	var result struct {
		ID     string `json:"id"`
		TaskID string `json:"task_id"`
	}
	res, err := g.egress.Do(up)
	if err == nil {
		defer res.Body.Close()
		if res.StatusCode >= 200 && res.StatusCode < 300 {
			if decodeMedia(res.Body, &result) == nil {
				if result.ID == "" {
					result.ID = result.TaskID
				}
				if upstreamVideoID.MatchString(result.ID) && (result.TaskID == "" || result.ID == result.TaskID) {
					status = "submitted"
				}
			}
		} else if res.StatusCode >= 400 && res.StatusCode < 500 && res.StatusCode != 408 && res.StatusCode != 409 {
			status = "failed"
		}
	}
	if status == "submitted" {
		return status, result.ID
	}
	return status, ""
}

func decodeMedia(reader io.Reader, target any) error {
	payload, err := io.ReadAll(io.LimitReader(reader, maxBody+1))
	if err != nil {
		return err
	}
	if len(payload) > maxBody {
		return errors.New("oversized media response")
	}
	return json.Unmarshal(payload, target)
}

func (j videoJob) upstreamURL(content bool) (string, error) {
	if !upstreamVideoID.MatchString(j.UpstreamID) || j.Key == "" {
		return "", errors.New("invalid video task binding")
	}
	path := peernet.VideoPath + "/" + j.UpstreamID
	if content {
		path += "/content"
	}
	return upstreamURL(j.Endpoint, path)
}

func (g *gateway) fetchVideo(ctx context.Context, j videoJob, content bool) (*http.Response, error) {
	endpoint, err := j.upstreamURL(content)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+j.Key)
	return g.egress.Do(req)
}

func (g *gateway) readVideo(w http.ResponseWriter, r *http.Request, secret, id string, content bool) {
	var j videoJob
	if err := g.control(r.Context(), "/video/"+id+"/resolve", map[string]any{"secret": secret, "gatewayId": g.id}, &j); err != nil {
		controlFailure(w, err)
		return
	}
	if j.ID != id {
		fail(w, 502, "Invalid video task binding")
		return
	}
	if !content {
		videoState(w, id, j.Status, 200)
		return
	}
	if j.Status != "succeeded" && j.Status != "completed" {
		fail(w, http.StatusConflict, "Video is not available")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Minute)
	defer cancel()
	res, err := g.fetchVideo(ctx, j, true)
	if err != nil {
		fail(w, 502, "Video download unavailable")
		return
	}
	defer res.Body.Close()
	// The gateway media route may also return a signed CDN redirect. Fetch it without credentials.
	if res.StatusCode >= 300 && res.StatusCode < 400 {
		loc, err := res.Location()
		if err != nil || loc.Scheme != "https" || loc.Host == "" || loc.User != nil || loc.Fragment != "" {
			fail(w, 502, "Invalid media response")
			return
		}
		download, err := http.NewRequestWithContext(ctx, http.MethodGet, loc.String(), nil)
		if err != nil {
			fail(w, 502, "Invalid media response")
			return
		}
		client := imageDownloadClient()
		client.Timeout = 0 // The media context bounds the entire stream.
		client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
		res, err = client.Do(download)
		if err != nil {
			fail(w, 502, "Video download unavailable")
			return
		}
		defer res.Body.Close()
	}
	mediaType, _, parseErr := mime.ParseMediaType(res.Header.Get("Content-Type"))
	if res.StatusCode != http.StatusOK || parseErr != nil || mediaType != "video/mp4" {
		fail(w, 502, "Video content unavailable")
		return
	}
	w.Header().Set("Content-Type", "video/mp4")
	w.Header().Set("Cache-Control", "private, no-store")
	if n := res.Header.Get("Content-Length"); n != "" {
		w.Header().Set("Content-Length", n)
	}
	if _, err := io.Copy(w, res.Body); err != nil {
		panic(http.ErrAbortHandler) // Both HTTP and the RPC transport must signal an incomplete media stream.
	}
}

// The control plane stores the pending set so a gateway restart resumes existing tasks.
func (g *gateway) pollVideoJobs(ctx context.Context) {
	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()
	for {
		var jobs []videoJob
		if g.control(ctx, "/video/pending", map[string]any{"gatewayId": g.id}, &jobs) == nil {
			sem := make(chan struct{}, 8)
			var wg sync.WaitGroup
			for _, j := range jobs {
				if ctx.Err() != nil {
					break
				}
				wg.Add(1)
				sem <- struct{}{}
				go func(j videoJob) { defer wg.Done(); defer func() { <-sem }(); g.refreshVideo(ctx, j) }(j)
			}
			wg.Wait()
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// Only a fixed, reference-free quote with a matching settled charge can corroborate
// missing upstream duration. If the supplier also provided a duration, it must agree.
func agreesWithDuration(raw json.RawMessage, seconds int) bool {
	if len(raw) == 0 || string(raw) == "null" {
		return true
	}
	var value json.Number
	if len(raw) > 32 || json.Unmarshal(raw, &value) != nil {
		return false
	}
	if !videoSeconds.MatchString(value.String()) {
		return false
	}
	whole, _, _ := strings.Cut(value.String(), ".")
	n, err := strconv.Atoi(whole)
	return err == nil && n == seconds
}

func (g *gateway) refreshVideo(parent context.Context, j videoJob) {
	if uuid.Validate(j.ID) != nil || j.ReportToken == "" {
		return
	}
	ctx, cancel := context.WithTimeout(parent, 15*time.Second)
	defer cancel()
	res, err := g.fetchVideo(ctx, j, false)
	if err != nil {
		return
	}
	defer res.Body.Close()
	var data providerVideo
	if res.StatusCode != 200 || decodeMedia(res.Body, &data) != nil || ((data.ID == "" && data.TaskID == "") || (data.ID != "" && data.ID != j.UpstreamID) || (data.TaskID != "" && data.TaskID != j.UpstreamID)) {
		return
	}
	report := map[string]any{"gatewayId": g.id, "reportToken": j.ReportToken, "upstreamId": j.UpstreamID}
	switch data.Status {
	case "completed", "succeeded":
		report["status"] = "succeeded"
		report["videoResolution"] = j.Resolution
		if data.Billing.Settled && data.Billing.Cost != "" && (data.Resolution == "" || data.Resolution == j.Resolution) && agreesWithDuration(data.Duration, j.Seconds) && agreesWithDuration(data.Seconds, j.Seconds) {
			// The API verifies the supplier charge against the frozen cost before accepting seconds.
			report["billingSettled"] = true
			report["billingCostUsd"] = data.Billing.Cost.String()
			report["videoOutputSeconds"] = j.Seconds
			report["videoReferenceSeconds"] = 0
		}
	case "failed", "cancelled", "canceled", "expired":
		report["status"] = "failed"
	case "in_progress", "running":
		if j.Status == "running" || j.Status == "executing" {
			return
		}
		report["status"] = "running"
	default:
		return
	}
	g.finalize(ctx, "/video/"+j.ID+"/report", report)
}
