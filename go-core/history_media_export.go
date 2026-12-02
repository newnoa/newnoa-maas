package main

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"github.com/google/uuid"
)

const historyMediaPath = "/api/local/history-media/save"

var historyMediaName = regexp.MustCompile(`^newnoa-[a-z]+-[a-zA-Z0-9-]{1,80}\.(png|jpg|webp|gif|mp4|mp3|m4a|wav|flac)$`)

var historyMediaTypes = map[string]string{
	".png": "image/png", ".jpg": "image/jpeg", ".webp": "image/webp", ".gif": "image/gif",
	".mp4": "video/mp4", ".mp3": "audio/mpeg", ".m4a": "audio/mp4", ".wav": "audio/wav", ".flac": "audio/flac",
}

func historyMediaLimit(mediaType string) int64 {
	if mediaType == "video/mp4" {
		return 1 << 30
	}
	return 48 << 20
}

type historyMediaResult struct {
	Path    string `json:"path"`
	Already bool   `json:"already"`
}

func writeHistoryMedia(directory, name, account string, input io.Reader, limit int64, ready func() error) (historyMediaResult, error) {
	var result historyMediaResult
	if !historyMediaName.MatchString(name) {
		return result, errors.New("invalid media filename")
	}
	if err := historyDirectory(directory); err != nil {
		return result, err
	}
	root, err := os.OpenRoot(directory)
	if err != nil {
		return result, err
	}
	defer root.Close()
	owner := sha256.Sum256([]byte(account))
	name = hex.EncodeToString(owner[:8]) + "-" + name
	result.Path = filepath.Join(directory, name)
	existing := func() (bool, error) {
		info, err := root.Lstat(name)
		if errors.Is(err, os.ErrNotExist) {
			return false, nil
		}
		if err == nil && (!info.Mode().IsRegular() || info.Size() == 0) {
			err = errors.New("invalid existing media export")
		}
		return err == nil, err
	}
	if result.Already, err = existing(); err != nil || result.Already {
		return result, err
	}
	temporary := ".newnoa-media-" + uuid.NewString() + ".partial"
	file, err := root.OpenFile(temporary, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return result, err
	}
	defer root.Remove(temporary)
	size, err := io.Copy(file, io.LimitReader(input, limit+1))
	if err == nil && (size == 0 || size > limit) {
		err = errors.New("invalid media size")
	}
	if err == nil {
		err = file.Sync()
	}
	if closeErr := file.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return result, err
	}
	if err = ready(); err != nil {
		return result, err
	}
	if err := root.Link(temporary, name); err != nil {
		if !errors.Is(err, os.ErrExist) {
			return result, err
		}
		result.Already, err = existing()
		if err != nil || !result.Already {
			return result, errors.New("media export changed concurrently")
		}
	}
	return result, nil
}

func (c *core) historyMediaSave(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	token, bearer := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if !bearer || token == "" {
		w.WriteHeader(http.StatusUnauthorized)
		return
	}
	name := r.URL.Query().Get("name")
	mediaType := historyMediaTypes[filepath.Ext(name)]
	limit := historyMediaLimit(mediaType)
	if r.Method != http.MethodPost || len(r.URL.Query()["name"]) != 1 || len(r.URL.Query()) != 1 ||
		!historyMediaName.MatchString(name) || mediaType == "" || mediaType != r.Header.Get("Content-Type") || r.ContentLength > limit {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	if !c.updateGate.begin() {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	defer c.updateGate.end()
	account, err := c.historyIdentity(token)
	if err != nil {
		w.WriteHeader(http.StatusUnauthorized)
		return
	}
	history, err := c.historyStore()
	if err != nil {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	manager, err := history.manager.forAccount(account)
	if err != nil {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	manager.mu.Lock()
	directory := manager.config.ExportDirectory
	manager.mu.Unlock()
	_ = http.NewResponseController(w).SetReadDeadline(time.Now().Add(5 * time.Minute))
	result, err := writeHistoryMedia(directory, name, account, r.Body, limit, func() error {
		return r.Context().Err()
	})
	if err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	_ = json.NewEncoder(w).Encode(result)
}
