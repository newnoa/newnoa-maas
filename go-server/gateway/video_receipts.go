package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/google/uuid"
)

// A receipt is an undelivered control-plane report. It never contains the upstream key,
// the customer's prompt or the user's credential, and can never trigger a provider POST.
type videoReceipt struct {
	Kind       string `json:"kind,omitempty"`
	RequestID  string `json:"requestId"`
	GatewayID  string `json:"gatewayId"`
	Permit     string `json:"permit"`
	Status     string `json:"status"`
	UpstreamID string `json:"upstreamId,omitempty"`
}

func videoReceiptDir() string {
	if path := os.Getenv("NEWNOA_VIDEO_RECEIPT_DIR"); path != "" {
		return path
	}
	state := os.Getenv("XDG_STATE_HOME")
	if state == "" {
		home, err := os.UserHomeDir()
		if err != nil {
			return ""
		}
		state = filepath.Join(home, ".local", "state")
	}
	return filepath.Join(state, "newnoa-gateway", "video-receipts")
}

func (g *gateway) prepareVideoReceipt(id string) (*os.File, error) {
	dir := g.videoReceipts
	if !filepath.IsAbs(dir) {
		return nil, errors.New("invalid video receipt directory")
	}
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, err
	}
	info, err := os.Lstat(dir)
	if err != nil || !info.IsDir() || info.Mode().Perm()&0077 != 0 {
		return nil, errors.New("video receipt directory must be private")
	}
	return os.CreateTemp(dir, "."+id+"-*.tmp")
}

func (receipt videoReceipt) save(f *os.File) error {
	if err := json.NewEncoder(f).Encode(receipt); err != nil {
		return err
	}
	if err := f.Sync(); err != nil {
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	dir := filepath.Dir(f.Name())
	if err := os.Rename(f.Name(), filepath.Join(dir, receipt.RequestID+".json")); err != nil {
		return err
	}
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

func (g *gateway) deliverVideoReceipt(ctx context.Context, receipt videoReceipt) error {
	kind := receipt.Kind
	if kind == "" {
		kind = "video"
	} // Previously persisted receipts have no kind.
	if kind != "video" && kind != "music" {
		return errors.New("invalid media receipt kind")
	}
	reportPath := "/" + kind + "/" + receipt.RequestID + "/report"
	body := map[string]any{"gatewayId": g.id, "permit": receipt.Permit, "status": receipt.Status}
	if receipt.UpstreamID != "" {
		body["upstreamId"] = receipt.UpstreamID
	}
	if receipt.Status == "not_sent" {
		// A lost consume reply may have committed. Only the API knows which close is applicable.
		body["status"] = "failed"
		err := g.finalize(ctx, reportPath, body)
		var rejection *controlError
		if !errors.As(err, &rejection) || rejection.status != 409 {
			return err
		}
		body["status"] = "cancelled"
		body["executionClosed"] = true
		return g.finalize(ctx, "/requests/"+receipt.RequestID+"/finalize", body)
	}
	return g.finalize(ctx, reportPath, body)
}

func (g *gateway) replayVideoReceipts(ctx context.Context) {
	dir, err := os.Open(g.videoReceipts)
	if errors.Is(err, os.ErrNotExist) {
		return
	}
	if err != nil {
		log.Print("video receipt directory unavailable")
		return
	}
	defer dir.Close()
	info, err := dir.Stat()
	if err != nil || !info.IsDir() || info.Mode().Perm()&0077 != 0 {
		log.Print("refusing to replay video reports from a non-private directory")
		return
	}
	for ctx.Err() == nil {
		entries, readErr := dir.ReadDir(64)
		for _, entry := range entries {
			if !entry.Type().IsRegular() {
				continue
			}
			name := entry.Name()
			id, ok := strings.CutSuffix(name, ".json")
			if !ok && strings.HasPrefix(name, ".") && strings.HasSuffix(name, ".tmp") && len(name) > 38 && name[37] == '-' {
				// An old staging file may hold the only complete receipt if rename was interrupted.
				info, err := entry.Info()
				if err != nil || time.Since(info.ModTime()) < 5*time.Minute {
					continue
				}
				if info.Size() == 0 {
					os.Remove(filepath.Join(g.videoReceipts, name))
					continue
				}
				id, ok = name[1:37], true
			}
			if !ok || uuid.Validate(id) != nil {
				continue
			}
			path := filepath.Join(g.videoReceipts, name)
			f, err := os.Open(path)
			if err != nil {
				continue
			}
			raw, err := io.ReadAll(io.LimitReader(f, 4097))
			f.Close()
			var receipt videoReceipt
			if err != nil || len(raw) > 4096 || json.Unmarshal(raw, &receipt) != nil || receipt.RequestID != id || receipt.GatewayID != g.id || receipt.Permit == "" ||
				!(receipt.Status == "submitted" && upstreamVideoID.MatchString(receipt.UpstreamID) || (receipt.Status == "failed" || receipt.Status == "unknown" || receipt.Status == "not_sent") && receipt.UpstreamID == "") {
				log.Printf("invalid video delivery receipt request=%s", id)
				continue
			}
			if err = g.deliverVideoReceipt(ctx, receipt); err != nil {
				if ctx.Err() != nil {
					return
				}
				var rejection *controlError
				if !errors.As(err, &rejection) || rejection.status >= 500 || rejection.status == 429 {
					return
				}
				log.Printf("video receipt delivery rejected request=%s status=%d", id, rejection.status)
				continue
			}
			if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
				log.Printf("video receipt cleanup pending request=%s", id)
			}
		}
		if readErr != nil {
			return
		}
	}
}

func (g *gateway) retryVideoReceipts(ctx context.Context) {
	t := time.NewTicker(10 * time.Second)
	defer t.Stop()
	for {
		g.replayVideoReceipts(ctx)
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}
