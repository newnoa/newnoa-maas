package main

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestMusicOptions(t *testing.T) {
	for _, body := range []string{`{"model":"Suno","operation":"cover","prompt":"x"}`, `{"model":"Suno","operation":"music","webhook_url":"https://invalid","prompt":"y"}`, `{"model":"Suno","max_mode":true,"prompt":"x"}`, `{"model":"Suno","operation":"lyrics","prompt":""}`, `{"model":"Suno","custom":true,"instrumental":true,"duration":361}`, `{"model":"Suno","version":"v7","prompt":"x"}`} {
		if _, err := parseMusicInput([]byte(body)); err == nil {
			t.Error("invalid options admitted", body)
		}
	}
	input, err := parseMusicInput([]byte(`{"model":"Suno","custom":true,"instrumental":true,"style_weight":0,"duration":360,"max_mode":true,"version":"v6-wild"}`))
	if err != nil || input.StyleWeight == nil || *input.StyleWeight != 0 || input.Operation != "music" {
		t.Fatal(input, err)
	}
}

func TestMusicPollRecoversBoundJobAndReportsLyrics(t *testing.T) {
	const id = "a5602a00-d939-48c1-a9c5-07fb46d4555c"
	var statusID = "provider-job"
	supplier := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/music/tasks/provider-job" || r.Header.Get("Authorization") != "Bearer private-key" || r.Method != "GET" {
			t.Error("incorrect supplier read")
		}
		json.NewEncoder(w).Encode(map[string]any{"task_id": statusID, "status": "SUCCESS", "operation": "lyrics", "data": map[string]any{"lyrics": map[string]string{"title": "song", "text": "verse"}}})
	}))
	defer supplier.Close()
	reports := 0
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		if r.URL.Path != "/api/v1/internal/music/"+id+"/report" || r.Header.Get("Authorization") != "Bearer internal" || !strings.Contains(string(raw), `"status":"succeeded"`) || !strings.Contains(string(raw), `"reportToken":"token"`) || strings.Contains(string(raw), "private-key") {
			t.Error("incorrect report", string(raw))
		}
		reports++
	}))
	defer api.Close()
	g := gateway{id: "gw", api: api.URL, token: "internal", client: api.Client(), egress: supplier.Client()}
	j := musicJob{Operation: "lyrics", videoJob: videoJob{ID: id, UpstreamID: "provider-job", Key: "private-key", ReportToken: "token", Endpoint: supplier.URL + "/v1/music/generations"}}
	statusID = "other"
	g.refreshMusic(context.Background(), j)
	statusID = "provider-job"
	g.refreshMusic(context.Background(), j)
	if reports != 1 {
		t.Fatalf("reports=%d", reports)
	}
}
