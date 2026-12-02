package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	peernet "github.com/newnoa/newnoa-maas/go-server/network"
)

type musicInput struct {
	Model        string   `json:"model"`
	Operation    string   `json:"operation"`
	Prompt       string   `json:"prompt,omitempty"`
	Custom       bool     `json:"custom,omitempty"`
	Instrumental bool     `json:"instrumental,omitempty"`
	Version      string   `json:"version,omitempty"`
	Title        string   `json:"title,omitempty"`
	Style        string   `json:"style,omitempty"`
	Tags         string   `json:"tags,omitempty"`
	NegativeTags string   `json:"negative_tags,omitempty"`
	VocalGender  string   `json:"vocal_gender,omitempty"`
	AutoLyrics   bool     `json:"auto_lyrics,omitempty"`
	StyleWeight  *float64 `json:"style_weight,omitempty"`
	Weirdness    *float64 `json:"weirdness_constraint,omitempty"`
	AudioWeight  *float64 `json:"audio_weight,omitempty"`
	Variety      string   `json:"variety,omitempty"`
	MaxMode      bool     `json:"max_mode,omitempty"`
	AudioFormat  string   `json:"audio_format,omitempty"`
	Duration     *int     `json:"duration,omitempty"`
}

func parseMusicInput(raw []byte) (musicInput, error) {
	var m musicInput
	d := json.NewDecoder(bytes.NewReader(raw))
	d.DisallowUnknownFields()
	if !utf8.Valid(raw) || d.Decode(&m) != nil || d.Decode(new(any)) != io.EOF || strings.TrimSpace(m.Model) == "" || len(m.Model) > 200 {
		return m, errors.New("invalid music request fields")
	}
	if m.Operation == "" {
		m.Operation = "music"
	}
	if m.Operation != "music" && m.Operation != "lyrics" {
		return m, errors.New("supported operations are music and lyrics")
	}
	if m.Operation == "lyrics" && (m.Custom || m.MaxMode || m.Instrumental) {
		return m, errors.New("invalid lyrics options")
	}
	if !(m.Custom && m.Instrumental) && strings.TrimSpace(m.Prompt) == "" {
		return m, errors.New("prompt is required")
	}
	limit := 3000
	if m.Custom {
		limit = 5000
	}
	if utf8.RuneCountInString(m.Prompt) > limit || utf8.RuneCountInString(m.Title) > 80 || utf8.RuneCountInString(m.Style) > 1000 || utf8.RuneCountInString(m.Tags) > 1000 || (m.Style != "" && m.Tags != "") {
		return m, errors.New("invalid music prompt, title or style")
	}
	if !m.Custom && (m.Title != "" || m.Style != "" || m.Tags != "" || m.NegativeTags != "" || m.AutoLyrics || m.MaxMode || m.Duration != nil) {
		return m, errors.New("these music options require custom mode")
	}
	if m.Duration != nil && (*m.Duration < 10 || *m.Duration > 360) {
		return m, errors.New("duration must be 10 to 360 seconds")
	}
	if !slices.Contains([]string{"", "v6", "v6-mini", "v6-wild"}, m.Version) || !slices.Contains([]string{"", "Male", "Female"}, m.VocalGender) || !slices.Contains([]string{"", "off", "normal", "high", "extra", "max"}, m.Variety) || !slices.Contains([]string{"", "mp3", "m4a", "wav"}, m.AudioFormat) {
		return m, errors.New("unsupported music option")
	}
	for _, weight := range []*float64{m.StyleWeight, m.Weirdness, m.AudioWeight} {
		if weight != nil && (*weight < 0 || *weight > 1) {
			return m, errors.New("music weights must be between zero and one")
		}
	}
	return m, nil
}

type musicTrack struct {
	Index    int    `json:"index"`
	Title    string `json:"title"`
	Lyrics   string `json:"lyrics"`
	HasAudio bool   `json:"hasAudio"`
}
type musicJob struct {
	videoJob
	Operation string       `json:"musicOperation"`
	Tracks    []musicTrack `json:"tracks"`
}

func musicState(w http.ResponseWriter, id, status string, code int) {
	writeMusicResult(w, musicJob{videoJob: videoJob{ID: id, Status: status}}, code)
}
func writeMusicResult(w http.ResponseWriter, j musicJob, code int) {
	state := publicMediaStatus(j.Status)
	body := map[string]any{"object": "music.task", "id": j.ID, "task_id": j.ID, "status": state}
	if j.Operation == "music" || j.Operation == "lyrics" {
		body["operation"] = j.Operation
	}
	if state == "completed" && j.Tracks != nil {
		assets := []map[string]string{}
		tracks := []map[string]any{}
		data := map[string]any{}
		for _, t := range j.Tracks {
			if t.Index < 0 || t.Index >= 8 {
				continue
			}
			if _, exists := data["lyrics"]; !exists && t.Lyrics != "" {
				data["lyrics"] = map[string]string{"title": t.Title, "text": t.Lyrics}
			}
			if !t.HasAudio {
				continue
			}
			path := peernet.MusicTasksPath + j.ID + "/content?index=" + strconv.Itoa(t.Index)
			assets = append(assets, map[string]string{"type": "audio", "url": path})
			tracks = append(tracks, map[string]any{"index": t.Index, "audio_url": path, "title": t.Title})
		}
		if len(assets) > 0 {
			body["url"] = assets[0]["url"]
		}
		data["music"] = tracks
		data["result"] = map[string]any{"music": tracks}
		body["assets"], body["data"] = assets, data
	}
	w.Header().Set("Cache-Control", "private, no-store")
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(body)
}

func (g *gateway) readMusic(w http.ResponseWriter, r *http.Request, secret, id string, content bool, index int) {
	params := map[string]any{"secret": secret, "gatewayId": g.id}
	if index < 0 {
		var job musicJob
		if err := g.control(r.Context(), "/music/"+id+"/resolve", params, &job); err != nil {
			controlFailure(w, err)
			return
		}
		if job.ID != id {
			fail(w, 502, "Invalid music task binding")
			return
		}
		if content && publicMediaStatus(job.Status) != "completed" {
			fail(w, http.StatusConflict, "Music result unavailable")
			return
		}
		writeMusicResult(w, job, http.StatusOK)
		return
	}
	params["index"] = index
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Minute)
	defer cancel()
	req, err := g.controlRequest(ctx, "/music/"+id+"/content", params)
	if err != nil {
		controlFailure(w, err)
		return
	}
	client := *g.client
	client.Timeout = 0
	res, err := client.Do(req)
	if err != nil {
		controlFailure(w, err)
		return
	}
	defer res.Body.Close()
	if res.StatusCode != 200 {
		if res.StatusCode >= 400 && res.StatusCode < 500 {
			fail(w, res.StatusCode, http.StatusText(res.StatusCode))
		} else {
			fail(w, 503, "Stored audio unavailable")
		}
		return
	}
	typ, _, err := mime.ParseMediaType(res.Header.Get("Content-Type"))
	if err != nil || !slices.Contains([]string{"audio/mpeg", "audio/mp4", "audio/x-m4a", "audio/wav", "audio/x-wav", "audio/wave", "audio/vnd.wave"}, typ) {
		fail(w, 502, "Invalid stored audio")
		return
	}
	w.Header().Set("Cache-Control", "private, no-store")
	w.Header().Set("Content-Type", typ)
	if res.ContentLength >= 0 {
		w.Header().Set("Content-Length", strconv.FormatInt(res.ContentLength, 10))
	}
	if _, err := io.Copy(w, res.Body); err != nil {
		panic(http.ErrAbortHandler)
	}
}

type providerMusic struct {
	ID        string `json:"id"`
	TaskID    string `json:"task_id"`
	Status    string `json:"status"`
	Operation string `json:"operation"`
}

func (g *gateway) fetchMusic(ctx context.Context, j musicJob) (m providerMusic, ok bool) {
	if !upstreamVideoID.MatchString(j.UpstreamID) || j.Key == "" {
		return
	}
	path := peernet.MusicTasksPath + j.UpstreamID
	endpoint, err := upstreamURL(j.Endpoint, path)
	if err != nil {
		return
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return
	}
	req.Header.Set("Authorization", "Bearer "+j.Key)
	res, err := g.egress.Do(req)
	if err != nil {
		return
	}
	defer res.Body.Close()
	if res.StatusCode != 200 || decodeMedia(res.Body, &m) != nil {
		return
	}
	ok = (m.TaskID == "" || m.TaskID == j.UpstreamID) && (m.ID == "" || m.ID == j.UpstreamID) && (m.TaskID != "" || m.ID != "") && (m.Operation == "" || m.Operation == j.Operation)
	return
}

func (g *gateway) refreshMusic(parent context.Context, j musicJob) {
	if uuid.Validate(j.ID) != nil || j.ReportToken == "" {
		return
	}
	ctx, cancel := context.WithTimeout(parent, 2*time.Minute)
	defer cancel()
	m, ok := g.fetchMusic(ctx, j)
	if !ok {
		return
	}
	report := map[string]any{"gatewayId": g.id, "reportToken": j.ReportToken, "upstreamId": j.UpstreamID}
	switch strings.ToLower(m.Status) {
	case "success", "succeeded", "completed":
		// Java fetches only the frozen supplier task and settles after it has stored the assets.
		report["status"] = "succeeded"
	case "failure", "failed", "cancelled", "canceled", "expired":
		report["status"] = "failed"
	case "processing", "in_progress", "running":
		if j.Status == "running" || j.Status == "executing" {
			return
		}
		report["status"] = "running"
	default:
		return
	}
	// The API may be downloading audio during this call. Retry through its durable pending set.
	req, err := g.controlRequest(ctx, "/music/"+j.ID+"/report", report)
	if err != nil {
		return
	}
	client := *g.client
	client.Timeout = 0
	res, err := client.Do(req)
	if err == nil {
		defer res.Body.Close()
		io.Copy(io.Discard, io.LimitReader(res.Body, 4096))
	}
}

func (g *gateway) pollMusicJobs(ctx context.Context) {
	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()
	for {
		var jobs []musicJob
		if g.control(ctx, "/music/pending", map[string]any{"gatewayId": g.id}, &jobs) == nil {
			sem := make(chan struct{}, 4)
			var wg sync.WaitGroup
			for _, j := range jobs {
				if ctx.Err() != nil {
					break
				}
				sem <- struct{}{}
				wg.Add(1)
				go func() { defer wg.Done(); defer func() { <-sem }(); g.refreshMusic(ctx, j) }()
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
