package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestVideoHistoryStoredRecordsAndFilters(t *testing.T) {
	ctx := context.Background()
	repo, err := openHistoryRepository(ctx, defaultHistoryDatabase(t.TempDir()))
	if err != nil {
		t.Fatal(err)
	}
	defer repo.Close()
	for _, scope := range []string{"own", "others"} {
		record := map[string]any{"id": "saved", "model": "movie", "modelCategory": "video", "createdAt": time.Now().UTC().Format(time.RFC3339Nano), "request": "original submission", "response": "accepted", "keyId": "my-key", "pointsConsumed": "0.000000"}
		if err := repo.Save(ctx, "viewer", scope, record); err != nil {
			t.Fatal(err)
		}
		if err := repo.Enrich(ctx, "viewer", scope, "saved", map[string]any{"modelCategory": "video", "videoResolution": "480p", "videoOutputSeconds": "4.000001", "videoReferencePointsPerSecond": "60.000000"}); err != nil {
			t.Fatal(err)
		}
		query := historyQuery{Scope: scope, ModelCategory: "video", Limit: 10}
		if err := query.validate(); err != nil {
			t.Fatal(err)
		}
		got, err := repo.Query(ctx, "viewer", query)
		if err != nil || len(got.Items) != 1 || got.Items[0]["videoOutputSeconds"] != "4.000001" || got.Items[0]["modelType"] != "video" {
			t.Fatalf("archived video %+v %v", got, err)
		}
		if rows, err := repo.Query(ctx, "viewer", historyQuery{Scope: scope, ModelCategory: "text", Limit: 10}); err != nil || len(rows.Items) != 0 {
			t.Fatal(rows, err)
		}
		keys, err := repo.Filters(ctx, "viewer", historyFilterQuery{Scope: scope, ModelCategory: "video", Kind: "keys", Limit: 10})
		if err != nil || len(keys.Items) != 1 || keys.Items[0].ID != "my-key" {
			t.Fatal(keys, err)
		}
		for _, format := range []string{"csv", "json"} {
			out, err := writeHistoryExport(ctx, repo, "viewer", query, format, t.TempDir(), nil, nil)
			if err != nil {
				t.Fatal(err)
			}
			raw, err := os.ReadFile(out.Path)
			if err != nil || !strings.Contains(string(raw), "4.000001") {
				t.Fatal(format, string(raw), err)
			}
		}
	}
}

func TestVideoHistoryOffDoesNotCaptureSyncOrReadConsumption(t *testing.T) {
	const account = "00000000-0000-0000-0000-000000000001"
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		t.Errorf("disabled storage contacted %s", r.URL.Path)
		w.WriteHeader(500)
	}))
	defer server.Close()
	c := newCore(t.TempDir(), server.URL)
	c.control = server.URL
	h, err := c.historyStore()
	if err != nil {
		t.Fatal(err)
	}
	m, err := h.manager.forAccount(account)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { c.shutdown(); m.store.Close(); h.db.Close() }()
	forwarded := false
	handler := h.capture(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { forwarded = true; w.WriteHeader(202) }), account, "key")
	handler.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("POST", "/v1/videos", strings.NewReader(`{"model":"video","prompt":"[TEST]"}`)))
	if !forwarded || calls.Load() != 0 {
		t.Fatal(forwarded, calls.Load())
	}
	if err = h.hydrateConsumption(context.Background(), account, "sample", "Bearer fixture"); err != errHistoryDisabled {
		t.Fatal(err)
	}
	list, err := m.store.Query(context.Background(), account, historyQuery{Scope: "own", ModelCategory: "video", Limit: 10})
	if err != nil || list.Database != "off" || len(list.Items) != 0 {
		t.Fatal(list, err)
	}
}

func TestVideoHistoryCapturesOnlySubmissionWithLocalStorage(t *testing.T) {
	const account = "00000000-0000-0000-0000-000000000001"
	const rid = "00000000-0000-0000-0000-000000000002"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/v1/client/history/policy" {
			json.NewEncoder(w).Encode(map[string]any{"id": rid, "mode": "local"})
			return
		}
		t.Errorf("unexpected remote request %s", r.URL.Path)
		w.WriteHeader(500)
	}))
	defer server.Close()
	c := newCore(t.TempDir(), server.URL)
	c.control = server.URL
	configureTestHistorySQLite(t, c.home, account)
	h, err := c.historyStore()
	if err != nil {
		t.Fatal(err)
	}
	m, err := h.manager.forAccount(account)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { c.shutdown(); m.store.Close(); h.db.Close() }()
	handler := h.capture(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Newnoa-Request", rid)
		w.WriteHeader(202)
		w.Write([]byte(`{"id":"task"}`))
	}), account, "key")
	for _, item := range []struct{ method, path string }{{"POST", "/v1/videos"}, {"GET", "/v1/videos/" + rid + "/content"}} {
		req := httptest.NewRequest(item.method, item.path, strings.NewReader(`{"model":"example-video","prompt":"[TEST] capture"}`))
		handler.ServeHTTP(httptest.NewRecorder(), req)
	}
	got, err := m.store.Query(context.Background(), account, historyQuery{Scope: "own", ModelCategory: "video", Limit: 10})
	if err != nil || len(got.Items) != 1 || got.Items[0]["protocol"] != "/v1/videos" {
		t.Fatal(got, err)
	}
}
