package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"
)

func TestCompressionDailyStatsPersistAndIsolateAccounts(t *testing.T) {
	c := newCore(t.TempDir(), "https://example.invalid")
	defer c.shutdown()
	year, month, day := time.Now().In(compressionZone).Date()
	midnight := time.Date(year, month, day, 0, 0, 0, 0, compressionZone)
	now := midnight.UTC()
	if err := c.recordCompressionStats(context.Background(), "account-a", 1000, 700, now); err != nil {
		t.Fatal(err)
	}
	if err := c.recordCompressionStats(context.Background(), "account-a", 500, 500, now); err != nil {
		t.Fatal(err)
	}
	if err := c.recordCompressionStats(context.Background(), "account-b", 9000, 1000, now); err != nil {
		t.Fatal(err)
	}
	if err := c.recordCompressionStats(context.Background(), "account-a", 100, 50, now.Add(-time.Second)); err != nil {
		t.Fatal(err)
	}
	stats, err := c.readCompressionStats("account-a", now)
	if err != nil || stats.BeforeTokens != 1500 || stats.AfterTokens != 1200 || stats.Requests != 2 || stats.Day != midnight.Format(time.DateOnly) {
		t.Fatalf("%+v %v", stats, err)
	}
	h, _ := c.historyStore()
	h.db.Close()
	c.history = nil
	stats, err = c.readCompressionStats("account-a", now)
	if err != nil || stats.BeforeTokens != 1500 {
		t.Fatalf("restart: %+v %v", stats, err)
	}
	empty, err := c.readCompressionStats("unknown", now)
	if err != nil || empty.Requests != 0 {
		t.Fatalf("isolation: %+v %v", empty, err)
	}
	if err := c.recordCompressionStats(context.Background(), "account-a", 1, 2, now); err == nil {
		t.Fatal("invalid counters accepted")
	}
}

func TestCompressionCountersMatchForwardedBodyAndDisabledRequests(t *testing.T) {
	c := newCore(t.TempDir(), "https://example.invalid")
	defer c.shutdown()
	raw := compressionRequest("/v1/chat/completions", compressionFixture())
	const id = "81bc02ad-d602-48c6-8012-a3c6824b6cee"
	var forwarded []byte
	handler := c.compressInference(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		forwarded, _ = io.ReadAll(r.Body)
		w.Header().Set("X-Newnoa-Request", id)
		w.WriteHeader(200)
	}))
	send := func() {
		r := httptest.NewRequest("POST", "/v1/chat/completions", bytes.NewReader(raw))
		r.Header.Set("Content-Type", "application/json")
		r = r.WithContext(context.WithValue(r.Context(), compressionAccountContext{}, "account-a"))
		handler.ServeHTTP(httptest.NewRecorder(), r)
	}
	send()
	if bytes.Equal(raw, forwarded) {
		t.Fatal("body was not compressed")
	}
	before, after := countCompressionTokens(raw), countCompressionTokens(forwarded)
	saved, err := c.requestCompression("account-a", []string{id}, time.Now())
	if err != nil || saved[id] != strconv.Itoa(before-after) {
		t.Fatalf("request savings did not match forwarded body: %+v %v", saved, err)
	}
	if _, err := c.configureCompression(json.RawMessage(`{"enabled":false}`)); err != nil {
		t.Fatal(err)
	}
	send()
	if !bytes.Equal(raw, forwarded) {
		t.Fatal("disabled request changed")
	}
	stats, err := c.readCompressionStats("account-a", time.Now())
	if err != nil || stats.BeforeTokens != int64(before*2) || stats.AfterTokens != int64(after+before) || stats.Requests != 2 {
		t.Fatalf("%+v %v", stats, err)
	}
}

func TestCompressionStatsRPCUsesVerifiedIdentity(t *testing.T) {
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		json.NewEncoder(w).Encode(map[string]string{"id": "00000000-0000-0000-0000-000000000001"})
	}))
	defer api.Close()
	c := newCore(t.TempDir(), api.URL)
	c.control = api.URL
	defer c.shutdown()
	if _, err := c.handle("proxy.compression.stats", json.RawMessage(`{}`)); err == nil {
		t.Fatal("anonymous stats accepted")
	}
	if _, err := c.handle("proxy.compression.stats", json.RawMessage(`{"session":"test","account":"other"}`)); err == nil {
		t.Fatal("caller-selected account accepted")
	}
	if _, err := c.handle("proxy.compression.stats", json.RawMessage(`{"session":"test"}`)); err != nil {
		t.Fatal(err)
	}
}

func TestCompressionDefaultsDistinguishOnlineAndLocalCore(t *testing.T) {
	t.Setenv("NEWNOA_ENV", "dev")
	t.Setenv("NEWNOA_PUBLIC_PROXY_ENABLED", "false")
	t.Setenv("NEWNOA_PROXY_COMPRESSION_DEFAULT", "")
	c := &core{}
	if !c.compressionStatus().Enabled {
		t.Fatal("local default must be on")
	}
	t.Setenv("NEWNOA_PROXY_COMPRESSION_DEFAULT", "false")
	if c.compressionStatus().Enabled {
		t.Fatal("online deployment override ignored")
	}
	t.Setenv("NEWNOA_PROXY_COMPRESSION_DEFAULT", "")
	t.Setenv("NEWNOA_ENV", "prd")
	if c.compressionStatus().Enabled {
		t.Fatal("production Core default must be off")
	}
	t.Setenv("NEWNOA_ENV", "dev")
	c.publicStateless = true
	if c.compressionStatus().Enabled {
		t.Fatal("public Core default must be off")
	}
}

func TestCompressionStatisticsCannotWaitForBusyHistoryConnection(t *testing.T) {
	c := newCore(t.TempDir(), "https://example.invalid")
	defer c.shutdown()
	h, err := c.historyStore()
	if err != nil {
		t.Fatal(err)
	}
	connection, err := h.db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer connection.Close()
	started := time.Now()
	err = c.recordCompressionStats(context.Background(), "account", 100, 80, time.Now())
	if err == nil || time.Since(started) > 250*time.Millisecond {
		t.Fatalf("busy database delayed inference: %v %v", err, time.Since(started))
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	started = time.Now()
	err = c.recordCompressionStats(ctx, "account", 100, 80, time.Now())
	if err == nil || time.Since(started) > 100*time.Millisecond {
		t.Fatal("cancellation ignored", err)
	}
}

func TestCompressionSavingsAreBoundToTheRequestAndAccount(t *testing.T) {
	c := newCore(t.TempDir(), "https://example.invalid")
	defer c.shutdown()
	now := time.Now()
	request := "81bc02ad-d602-48c6-8012-a3c6824b6cee"
	if err := c.recordRequestCompression(context.Background(), "first", request, 26, now); err != nil {
		t.Fatal(err)
	}
	own, err := c.requestCompression("first", []string{request}, now)
	if err != nil || own[request] != "26" {
		t.Fatalf("missing savings for owner: %v %v", own, err)
	}
	other, err := c.requestCompression("second", []string{request}, now)
	if err != nil || len(other) != 0 {
		t.Fatalf("other account could read request: %v %v", other, err)
	}
	expired, err := c.requestCompression("first", []string{request}, now.AddDate(0, 0, 7))
	if err != nil || len(expired) != 0 {
		t.Fatalf("expired request retained: %v %v", expired, err)
	}
}

func TestCompressionSavingsReportUnavailableHistoryWithoutOverwritingIt(t *testing.T) {
	home := t.TempDir()
	blocked := filepath.Join(home, ".newnoa")
	if err := os.WriteFile(blocked, []byte("existing"), 0600); err != nil {
		t.Fatal(err)
	}
	c := newCore(home, "https://example.invalid")
	defer c.shutdown()
	now := time.Now()
	id := "81bc02ad-d602-48c6-8012-a3c6824b6cee"
	if err := c.recordRequestCompression(context.Background(), "account", id, 4, now); err == nil {
		t.Fatal("recording succeeded with unavailable history")
	}
	if rows, err := c.requestCompression("account", []string{id}, now); err == nil || rows != nil {
		t.Fatalf("reading unavailable history produced %v, %v", rows, err)
	}
	if raw, err := os.ReadFile(blocked); err != nil || string(raw) != "existing" {
		t.Fatalf("existing file was affected: %v", err)
	}
}

func TestCompressionRequestStatsRPCPreservesSavedValuesAndReportsUnavailableStorage(t *testing.T) {
	const owner = "00000000-0000-0000-0000-000000000001"
	const other = "00000000-0000-0000-0000-000000000002"
	const id = "81bc02ad-d602-48c6-8012-a3c6824b6cee"
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Header.Get("Authorization") {
		case "Bearer fixture-owner":
			_, _ = io.WriteString(w, `{"id":"00000000-0000-0000-0000-000000000001"}`)
		case "Bearer fixture-other":
			_, _ = io.WriteString(w, `{"id":"00000000-0000-0000-0000-000000000002"}`)
		default:
			w.WriteHeader(http.StatusUnauthorized)
		}
	}))
	defer api.Close()
	c := newCore(t.TempDir(), api.URL)
	c.control = api.URL
	defer c.shutdown()
	now := time.Now()
	if err := c.recordRequestCompression(context.Background(), owner, id, 26, now); err != nil {
		t.Fatal(err)
	}
	// A duplicate observation must not revise the first measurement.
	if err := c.recordRequestCompression(context.Background(), owner, id, 99, now); err != nil {
		t.Fatal(err)
	}
	if err := c.recordRequestCompression(context.Background(), other, id, 8, now); err != nil {
		t.Fatal(err)
	}
	if err := c.recordRequestCompression(context.Background(), owner, id, 0, now); err == nil {
		t.Fatal("nonpositive request savings accepted")
	}
	command := func(session string) (compressionDailyStats, error) {
		raw, err := json.Marshal(map[string]any{"session": session, "requestIds": []string{id}})
		if err != nil {
			t.Fatal(err)
		}
		return c.compressionStatsCommand(raw)
	}
	for _, tc := range []struct{ session, saved string }{{"fixture-owner", "26"}, {"fixture-other", "8"}} {
		stats, err := command(tc.session)
		if err != nil || len(stats.SavedByRequest) != 1 || stats.SavedByRequest[id] != tc.saved {
			t.Fatalf("savings for %s = %v, %v", tc.session, stats, err)
		}
	}
	for _, raw := range []string{
		`{"session":"fixture-owner","requestIds":[]}`,
		`{"session":"fixture-owner","requestIds":["invalid"]}`,
		`{"session":"fixture-rejected","requestIds":["81bc02ad-d602-48c6-8012-a3c6824b6cee"]}`,
	} {
		if _, err := c.compressionStatsCommand(json.RawMessage(raw)); err == nil {
			t.Fatal("invalid request statistics command accepted")
		}
	}
	h, err := c.historyStore()
	if err != nil {
		t.Fatal(err)
	}
	if err := h.db.Close(); err != nil {
		t.Fatal(err)
	}
	if stats, err := command("fixture-owner"); err == nil || stats.SavedByRequest != nil {
		t.Fatalf("storage failure reported as successful request statistics: %v, %v", stats, err)
	}
}
