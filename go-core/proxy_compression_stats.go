package main

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"time"
)

type compressionAccountContext struct{}

type compressionDailyStats struct {
	Day            string            `json:"day"`
	BeforeTokens   int64             `json:"beforeTokens,string"`
	AfterTokens    int64             `json:"afterTokens,string"`
	Requests       int64             `json:"requests,string"`
	Encoding       string            `json:"encoding"`
	SavedByRequest map[string]string `json:"savedByRequest,omitempty"`
}

var compressionZone = time.FixedZone("UTC+8", 8*60*60)

func (c *core) recordRequestCompression(ctx context.Context, account, id string, saved int, at time.Time) error {
	if account == "" || !nodePattern.MatchString(id) || saved <= 0 {
		return errors.New("invalid compression request")
	}
	h, err := c.historyStore()
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, 25*time.Millisecond)
	defer cancel()
	_, err = h.db.ExecContext(ctx, `
  INSERT INTO proxy_compression_request(account,id,day,saved_tokens) VALUES(?,?,?,?)
  ON CONFLICT(account,id) DO NOTHING`, account, id, at.In(compressionZone).Format("2006-01-02"), saved)
	return err
}

func (c *core) requestCompression(account string, ids []string, at time.Time) (map[string]string, error) {
	h, err := c.historyStore()
	if err != nil {
		return nil, err
	}
	raw, err := json.Marshal(ids)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 250*time.Millisecond)
	defer cancel()
	rows, err := h.db.QueryContext(ctx, `
  SELECT id,saved_tokens FROM proxy_compression_request
  WHERE account=? AND day>=? AND id IN (SELECT value FROM json_each(?))`,
		account, at.In(compressionZone).AddDate(0, 0, -6).Format("2006-01-02"), string(raw))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	saved := make(map[string]string)
	for rows.Next() {
		var id string
		var count int64
		if err := rows.Scan(&id, &count); err != nil {
			return nil, err
		}
		saved[id] = strconv.FormatInt(count, 10)
	}
	return saved, rows.Err()
}

func (c *core) recordCompressionStats(ctx context.Context, account string, before, after int, at time.Time) error {
	if account == "" || before <= 0 || after < 0 || after > before {
		return errors.New("invalid compression counters")
	}
	h, err := c.historyStore()
	if err != nil {
		return err
	}
	day := at.In(compressionZone).Format("2006-01-02")
	ctx, cancel := context.WithTimeout(ctx, 25*time.Millisecond)
	defer cancel()
	tx, err := h.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, `INSERT INTO proxy_compression_daily(account,day,before_tokens,after_tokens,requests) VALUES(?,?,?,?,1) ON CONFLICT(account,day) DO UPDATE SET before_tokens=before_tokens+excluded.before_tokens,after_tokens=after_tokens+excluded.after_tokens,requests=requests+1`, account, day, before, after); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `DELETE FROM proxy_compression_daily WHERE day < ?`, at.In(compressionZone).AddDate(0, 0, -6).Format("2006-01-02")); err != nil {
		return err
	}
	if err = tx.Commit(); err != nil {
		return err
	}
	c.historyEvents.publish(account, historyCompressionChanged)
	return nil
}

func (c *core) readCompressionStats(account string, at time.Time) (compressionDailyStats, error) {
	result := compressionDailyStats{Day: at.In(compressionZone).Format("2006-01-02"), Encoding: "o200k_base"}
	h, err := c.historyStore()
	if err != nil {
		return result, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 250*time.Millisecond)
	defer cancel()
	if _, err = h.db.ExecContext(ctx, `DELETE FROM proxy_compression_daily WHERE day < ?`, at.In(compressionZone).AddDate(0, 0, -6).Format("2006-01-02")); err != nil {
		return result, err
	}
	err = h.db.QueryRowContext(ctx, `SELECT COALESCE(SUM(before_tokens),0),COALESCE(SUM(after_tokens),0),COALESCE(SUM(requests),0) FROM proxy_compression_daily WHERE account=? AND day=?`, account, result.Day).Scan(&result.BeforeTokens, &result.AfterTokens, &result.Requests)
	return result, err
}

func (c *core) compressionStatsCommand(raw json.RawMessage) (compressionDailyStats, error) {
	var input struct {
		Session    string   `json:"session"`
		RequestIDs []string `json:"requestIds"`
	}
	var fields map[string]json.RawMessage
	if len(raw) > 8192 || !strictCompressionJSON(raw, 4) || json.Unmarshal(raw, &fields) != nil ||
		fields["session"] == nil || len(fields) > 2 || len(fields) == 2 && fields["requestIds"] == nil ||
		json.Unmarshal(raw, &input) != nil || len(input.RequestIDs) > 100 {
		return compressionDailyStats{}, errors.New("invalid compression statistics command")
	}
	if fields["requestIds"] != nil && len(input.RequestIDs) == 0 {
		return compressionDailyStats{}, errors.New("invalid compression statistics command")
	}
	for _, id := range input.RequestIDs {
		if !nodePattern.MatchString(id) {
			return compressionDailyStats{}, errors.New("invalid compression request")
		}
	}
	account, err := c.historyIdentity(input.Session)
	if err != nil {
		return compressionDailyStats{}, err
	}
	now := time.Now()
	if len(input.RequestIDs) > 0 {
		saved, err := c.requestCompression(account, input.RequestIDs, now)
		return compressionDailyStats{SavedByRequest: saved}, err
	}
	return c.readCompressionStats(account, now)
}
