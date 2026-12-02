package main

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestBrowserHistoryMediaUsesAuthenticatedExportDirectoryInDocker(t *testing.T) {
	const account = "00000000-0000-0000-0000-000000000123"
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer test-media-session" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]string{"id": account})
	}))
	defer api.Close()
	core := newCore(t.TempDir(), api.URL)
	core.control = api.URL
	defer core.shutdown()
	config := defaultHistoryDatabase(core.home)
	config.Engine, config.ResumeEngine = "off", "sqlite"
	config.ExportDirectory = filepath.Join(core.home, "test-exports")
	config.SQLiteDirectory = filepath.Join(core.home, "test-sqlite")
	data, err := json.Marshal(config)
	if err != nil {
		t.Fatal(err)
	}
	settings := &historyManager{home: core.home, owner: account}
	if err := atomicFile(settings.configPath(), data); err != nil {
		t.Fatal(err)
	}
	history, err := core.historyStore()
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("NEWNOA_RUNTIME_MODE", "docker")
	manager, err := history.manager.forAccount(account)
	if err != nil || !manager.recordingDisabled() {
		t.Fatalf("expected default disabled call database, %v", err)
	}
	handler := browserBoundary((&browserAccount{core: core}).handler(http.HandlerFunc(core.historyMediaSave), api.URL))
	post := func(token string) *httptest.ResponseRecorder {
		request := httptest.NewRequest(http.MethodPost, "http://127.0.0.1"+historyMediaPath+"?name=newnoa-image-fixture.png", strings.NewReader("isolated media"))
		request.Header.Set("Content-Type", "image/png")
		if token != "" {
			request.Header.Set("Authorization", "Bearer "+token)
		}
		result := httptest.NewRecorder()
		handler.ServeHTTP(result, request)
		return result
	}
	if result := post(""); result.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated save returned %d", result.Code)
	}
	for _, already := range []bool{false, true} {
		response := post("test-media-session")
		var result historyMediaResult
		if err := json.Unmarshal(response.Body.Bytes(), &result); response.Code != http.StatusOK || err != nil || result.Already != already || filepath.Dir(result.Path) != manager.config.ExportDirectory {
			t.Fatalf("media response = %+v, %d, %v", result, response.Code, err)
		}
	}
}

func TestHistoryMediaExportKeepsCompleteAccountScopedFiles(t *testing.T) {
	directory := t.TempDir()
	name := "newnoa-audio-fixture-1.mp3"
	ready := func() error { return nil }
	save := func(account, contents string) (historyMediaResult, error) {
		return writeHistoryMedia(directory, name, account, strings.NewReader(contents), 8, ready)
	}
	first, err := save("first", "original")
	if err != nil || first.Already || filepath.Dir(first.Path) != directory {
		t.Fatalf("first save = %+v, %v", first, err)
	}
	again, err := save("first", "changed")
	if err != nil || !again.Already || again.Path != first.Path {
		t.Fatalf("repeated save = %+v, %v", again, err)
	}
	if data, err := os.ReadFile(first.Path); err != nil || string(data) != "original" {
		t.Fatalf("repeated save changed bytes: %q, %v", data, err)
	}
	if _, err := save("second", "too-large"); err == nil {
		t.Fatal("oversized bytes were accepted")
	}
	if _, err := writeHistoryMedia(directory, name, "second", strings.NewReader("cancelled"), 12,
		func() error { return errors.New("session cancelled") }); err == nil {
		t.Fatal("cancelled operation published a file")
	}
	second, err := save("second", "separate")
	if err != nil || second.Already || second.Path == first.Path {
		t.Fatalf("second account = %+v, %v", second, err)
	}
	if _, err := writeHistoryMedia(directory, "../other.mp3", "second", strings.NewReader("media"), 8, ready); err == nil {
		t.Fatal("invalid export name was accepted")
	}
	entries, err := os.ReadDir(directory)
	if err != nil || len(entries) != 2 {
		t.Fatalf("temporary files remain: %v, %v", entries, err)
	}
}
