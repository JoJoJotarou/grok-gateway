package store

import (
	"context"
	"fmt"
	"math"
	"time"
)

// RequestLog represents a single metadata-only request record (zero prompt/response content).
type RequestLog struct {
	ID                  int64  `json:"-"`
	KeyID               int64  `json:"-"`
	CreatedAt           int64  `json:"created_at"`
	Endpoint            string `json:"endpoint"`
	Model               string `json:"model"`
	TrafficType         string `json:"traffic_type"`
	StatusCode          int    `json:"status_code"`
	LatencyMs           int64  `json:"latency_ms"`
	UncachedInputTokens int64  `json:"uncached_input_tokens"`
	CachedInputTokens   int64  `json:"cached_input_tokens"`
	OutputTokens        int64  `json:"output_tokens"`
	ReasoningTokens     int64  `json:"reasoning_tokens"`
}

// UsageStats holds aggregated hard token metrics for a given time window and key.
type UsageStats struct {
	Requests            int64   `json:"requests"`
	TotalTokens         int64   `json:"total_tokens"`
	UncachedInputTokens int64   `json:"uncached_input_tokens"`
	CachedInputTokens   int64   `json:"cached_input_tokens"`
	OutputTokens        int64   `json:"output_tokens"`
	ReasoningTokens     int64   `json:"reasoning_tokens"`
	CacheHitRate        float64 `json:"cache_hit_rate"`
}

// EnqueueLog pushes a request log onto the bounded async writer queue without blocking.
// If the queue is full or the store is closing, the entry is dropped with a warning.
func (s *Store) EnqueueLog(entry RequestLog) {
	if entry.CreatedAt == 0 {
		entry.CreatedAt = time.Now().Unix()
	}
	if entry.TrafficType == "" {
		entry.TrafficType = TrafficInference
	}

	s.logChMu.RLock()
	defer s.logChMu.RUnlock()
	if s.closed {
		return
	}

	select {
	case s.logCh <- logCommand{entry: entry}:
	default:
		dropped := s.droppedLogs.Add(1)
		s.logger.Warn("request log queue full; dropping metadata entry", "dropped_total", dropped, "endpoint", entry.Endpoint)
	}
}

// Flush synchronously drains all currently queued logs and flushes dirty last_used_at updates.
func (s *Store) Flush(ctx context.Context) error {
	done := make(chan error, 1)

	s.logChMu.RLock()
	if s.closed {
		s.logChMu.RUnlock()
		return nil
	}
	select {
	case s.logCh <- logCommand{flush: done}:
		s.logChMu.RUnlock()
	case <-ctx.Done():
		s.logChMu.RUnlock()
		return ctx.Err()
	}

	select {
	case err := <-done:
		if err != nil {
			return err
		}
	case <-ctx.Done():
		return ctx.Err()
	}

	return s.flushLastUsed(ctx)
}

func (s *Store) runLogWriter() {
	defer close(s.writerDone)

	batch := make([]RequestLog, 0, logBatchSize)
	for cmd := range s.logCh {
		if cmd.flush != nil {
			err := s.writeBatch(batch)
			batch = batch[:0]
			cmd.flush <- err
			continue
		}

		batch = append(batch, cmd.entry)
		var flushChs []chan error

	drainLoop:
		for len(batch) < logBatchSize {
			select {
			case next, ok := <-s.logCh:
				if !ok {
					break drainLoop
				}
				if next.flush != nil {
					flushChs = append(flushChs, next.flush)
					break drainLoop
				}
				batch = append(batch, next.entry)
			default:
				break drainLoop
			}
		}

		err := s.writeBatch(batch)
		batch = batch[:0]
		for _, ch := range flushChs {
			ch <- err
		}
	}

	if len(batch) > 0 {
		if err := s.writeBatch(batch); err != nil {
			s.logger.Error("failed to drain final request_logs batch", "err", err)
		}
	}
}

func (s *Store) writeBatch(entries []RequestLog) error {
	if len(entries) == 0 {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	tx, err := s.writerDB.BeginTx(ctx, nil)
	if err != nil {
		s.logger.Error("begin request_logs tx failed", "err", err)
		return fmt.Errorf("begin request_logs tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	stmt, err := tx.PrepareContext(ctx, `
		INSERT INTO request_logs (
			key_id, created_at, endpoint, model, traffic_type,
			status_code, latency_ms,
			uncached_input_tokens, cached_input_tokens, output_tokens, reasoning_tokens
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
	`)
	if err != nil {
		s.logger.Error("prepare request_logs insert failed", "err", err)
		return fmt.Errorf("prepare request_logs insert: %w", err)
	}
	defer func() { _ = stmt.Close() }()

	for _, e := range entries {
		if _, err := stmt.ExecContext(
			ctx,
			e.KeyID,
			e.CreatedAt,
			e.Endpoint,
			e.Model,
			e.TrafficType,
			e.StatusCode,
			e.LatencyMs,
			e.UncachedInputTokens,
			e.CachedInputTokens,
			e.OutputTokens,
			e.ReasoningTokens,
		); err != nil {
			s.logger.Error("insert request_log failed", "err", err, "key_id", e.KeyID, "endpoint", e.Endpoint)
			return fmt.Errorf("insert request_log: %w", err)
		}
	}

	if err := tx.Commit(); err != nil {
		s.logger.Error("commit request_logs tx failed", "err", err)
		return fmt.Errorf("commit request_logs tx: %w", err)
	}
	return nil
}

// AggregateKeyUsageSince computes hard token statistics strictly scoped to keyID since sinceUnix.
func (s *Store) AggregateKeyUsageSince(ctx context.Context, keyID, sinceUnix int64) (UsageStats, error) {
	var st UsageStats
	err := s.readerDB.QueryRowContext(ctx, `
		SELECT
			COUNT(*),
			COALESCE(SUM(uncached_input_tokens), 0),
			COALESCE(SUM(cached_input_tokens), 0),
			COALESCE(SUM(output_tokens), 0),
			COALESCE(SUM(reasoning_tokens), 0)
		FROM request_logs
		WHERE key_id = ? AND created_at >= ?
	`, keyID, sinceUnix).Scan(
		&st.Requests,
		&st.UncachedInputTokens,
		&st.CachedInputTokens,
		&st.OutputTokens,
		&st.ReasoningTokens,
	)
	if err != nil {
		return UsageStats{}, fmt.Errorf("aggregate key usage: %w", err)
	}

	st.TotalTokens = st.UncachedInputTokens + st.CachedInputTokens + st.OutputTokens
	totalInput := st.UncachedInputTokens + st.CachedInputTokens
	if totalInput > 0 {
		rate := float64(st.CachedInputTokens) / float64(totalInput)
		st.CacheHitRate = math.Round(rate*10000) / 10000
	}
	return st, nil
}

// ListRecentLogsByKey returns up to limit most recent request logs strictly for keyID.
func (s *Store) ListRecentLogsByKey(ctx context.Context, keyID int64, limit int) ([]RequestLog, error) {
	if limit <= 0 {
		limit = 50
	}
	rows, err := s.readerDB.QueryContext(ctx, `
		SELECT
			id, key_id, created_at, endpoint, model, traffic_type,
			status_code, latency_ms,
			uncached_input_tokens, cached_input_tokens, output_tokens, reasoning_tokens
		FROM request_logs
		WHERE key_id = ?
		ORDER BY created_at DESC, id DESC
		LIMIT ?
	`, keyID, limit)
	if err != nil {
		return nil, fmt.Errorf("list recent logs: %w", err)
	}
	defer func() { _ = rows.Close() }()

	logs := make([]RequestLog, 0, limit)
	for rows.Next() {
		var lg RequestLog
		if err := rows.Scan(
			&lg.ID,
			&lg.KeyID,
			&lg.CreatedAt,
			&lg.Endpoint,
			&lg.Model,
			&lg.TrafficType,
			&lg.StatusCode,
			&lg.LatencyMs,
			&lg.UncachedInputTokens,
			&lg.CachedInputTokens,
			&lg.OutputTokens,
			&lg.ReasoningTokens,
		); err != nil {
			return nil, fmt.Errorf("scan request log: %w", err)
		}
		logs = append(logs, lg)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate request logs: %w", err)
	}
	return logs, nil
}

// CleanupExpiredLogs deletes request_logs rows older than retentionDays relative to now.
func (s *Store) CleanupExpiredLogs(ctx context.Context, retentionDays int, now time.Time) (int64, error) {
	if retentionDays <= 0 {
		return 0, nil
	}
	cutoff := now.Add(-time.Duration(retentionDays) * 24 * time.Hour).Unix()
	res, err := s.writerDB.ExecContext(ctx, `
		DELETE FROM request_logs WHERE created_at < ?
	`, cutoff)
	if err != nil {
		return 0, fmt.Errorf("cleanup expired logs: %w", err)
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("cleanup rows affected: %w", err)
	}
	return affected, nil
}
