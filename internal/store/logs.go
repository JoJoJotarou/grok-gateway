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

// AdminRequestLog includes key attribution alongside metadata-only request fields for /api/admin/logs.
type AdminRequestLog struct {
	RequestLog
	KeyID     int64  `json:"key_id"`
	KeyName   string `json:"key_name"`
	KeyPrefix string `json:"key_prefix"`
}

// ModelUsageStat summarizes request and token share for a single model across the pool.
type ModelUsageStat struct {
	Model               string  `json:"model"`
	Requests            int64   `json:"requests"`
	ErrorRequests       int64   `json:"error_requests"`
	TotalTokens         int64   `json:"total_tokens"`
	UncachedInputTokens int64   `json:"uncached_input_tokens"`
	CachedInputTokens   int64   `json:"cached_input_tokens"`
	OutputTokens        int64   `json:"output_tokens"`
	ReasoningTokens     int64   `json:"reasoning_tokens"`
	AvgLatencyMs        int64   `json:"avg_latency_ms"`
	RequestShare        float64 `json:"request_share"`
	TokenShare          float64 `json:"token_share"`
}

// TrafficUsageStat summarizes request volume per traffic lane (inference/media/websocket).
type TrafficUsageStat struct {
	TrafficType string  `json:"traffic_type"`
	Requests    int64   `json:"requests"`
	Share       float64 `json:"share"`
}

// AdminAnalytics holds pool-wide usage summary and model/traffic share breakdowns for /api/admin/analytics.
type AdminAnalytics struct {
	SinceUnix     int64              `json:"since_unix"`
	ErrorRequests int64              `json:"error_requests"`
	AvgLatencyMs  int64              `json:"avg_latency_ms"`
	Summary       UsageStats         `json:"summary"`
	Models        []ModelUsageStat   `json:"models"`
	TrafficTypes  []TrafficUsageStat `json:"traffic_types"`
}

// ListAdminRecentLogs returns recent pool-wide metadata logs with optional key and error filtering.
func (s *Store) ListAdminRecentLogs(ctx context.Context, keyID int64, errorsOnly bool, limit int) ([]AdminRequestLog, error) {
	if limit <= 0 {
		limit = 50
	}
	if limit > 200 {
		limit = 200
	}

	query := `
		SELECT
			l.id, l.key_id, k.name, k.key_prefix,
			l.created_at, l.endpoint, l.model, l.traffic_type,
			l.status_code, l.latency_ms,
			l.uncached_input_tokens, l.cached_input_tokens, l.output_tokens, l.reasoning_tokens
		FROM request_logs l
		JOIN api_keys k ON k.id = l.key_id
		WHERE 1=1
	`
	args := make([]any, 0, 3)
	if keyID > 0 {
		query += " AND l.key_id = ?"
		args = append(args, keyID)
	}
	if errorsOnly {
		query += " AND (l.status_code < 200 OR l.status_code >= 300) AND l.status_code != 101"
	}
	query += " ORDER BY l.created_at DESC, l.id DESC LIMIT ?"
	args = append(args, limit)

	rows, err := s.readerDB.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list admin recent logs: %w", err)
	}
	defer func() { _ = rows.Close() }()

	out := make([]AdminRequestLog, 0, limit)
	for rows.Next() {
		var lg AdminRequestLog
		if err := rows.Scan(
			&lg.ID,
			&lg.KeyID,
			&lg.KeyName,
			&lg.KeyPrefix,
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
			return nil, fmt.Errorf("scan admin request log: %w", err)
		}
		out = append(out, lg)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate admin request logs: %w", err)
	}
	return out, nil
}

// GetAdminAnalytics computes pool-wide usage totals, model distribution, and traffic shares since sinceUnix.
func (s *Store) GetAdminAnalytics(ctx context.Context, sinceUnix int64) (AdminAnalytics, error) {
	out := AdminAnalytics{
		SinceUnix:    sinceUnix,
		Models:       make([]ModelUsageStat, 0),
		TrafficTypes: make([]TrafficUsageStat, 0),
	}

	var avgLat float64
	err := s.readerDB.QueryRowContext(ctx, `
		SELECT
			COUNT(*),
			COALESCE(SUM(CASE WHEN (status_code < 200 OR status_code >= 300) AND status_code != 101 THEN 1 ELSE 0 END), 0),
			COALESCE(AVG(latency_ms), 0),
			COALESCE(SUM(uncached_input_tokens), 0),
			COALESCE(SUM(cached_input_tokens), 0),
			COALESCE(SUM(output_tokens), 0),
			COALESCE(SUM(reasoning_tokens), 0)
		FROM request_logs
		WHERE created_at >= ?
	`, sinceUnix).Scan(
		&out.Summary.Requests,
		&out.ErrorRequests,
		&avgLat,
		&out.Summary.UncachedInputTokens,
		&out.Summary.CachedInputTokens,
		&out.Summary.OutputTokens,
		&out.Summary.ReasoningTokens,
	)
	if err != nil {
		return AdminAnalytics{}, fmt.Errorf("query admin summary analytics: %w", err)
	}

	out.AvgLatencyMs = int64(math.Round(avgLat))
	out.Summary.TotalTokens = out.Summary.UncachedInputTokens + out.Summary.CachedInputTokens + out.Summary.OutputTokens
	if totalIn := out.Summary.UncachedInputTokens + out.Summary.CachedInputTokens; totalIn > 0 {
		out.Summary.CacheHitRate = math.Round((float64(out.Summary.CachedInputTokens)/float64(totalIn))*10000) / 10000
	}

	modelRows, err := s.readerDB.QueryContext(ctx, `
		SELECT
			CASE WHEN model != '' THEN model ELSE endpoint END AS model_key,
			COUNT(*) AS reqs,
			COALESCE(SUM(CASE WHEN (status_code < 200 OR status_code >= 300) AND status_code != 101 THEN 1 ELSE 0 END), 0) AS errs,
			COALESCE(SUM(uncached_input_tokens), 0) AS uncached_in,
			COALESCE(SUM(cached_input_tokens), 0) AS cached_in,
			COALESCE(SUM(output_tokens), 0) AS out_tok,
			COALESCE(SUM(reasoning_tokens), 0) AS reason_tok,
			COALESCE(AVG(latency_ms), 0) AS avg_lat
		FROM request_logs
		WHERE created_at >= ?
		GROUP BY model_key
		ORDER BY (uncached_in + cached_in + out_tok) DESC, reqs DESC
		LIMIT 20
	`, sinceUnix)
	if err != nil {
		return AdminAnalytics{}, fmt.Errorf("query model analytics: %w", err)
	}
	defer func() { _ = modelRows.Close() }()

	for modelRows.Next() {
		var m ModelUsageStat
		var mAvgLat float64
		if err := modelRows.Scan(
			&m.Model,
			&m.Requests,
			&m.ErrorRequests,
			&m.UncachedInputTokens,
			&m.CachedInputTokens,
			&m.OutputTokens,
			&m.ReasoningTokens,
			&mAvgLat,
		); err != nil {
			return AdminAnalytics{}, fmt.Errorf("scan model analytics: %w", err)
		}
		m.TotalTokens = m.UncachedInputTokens + m.CachedInputTokens + m.OutputTokens
		m.AvgLatencyMs = int64(math.Round(mAvgLat))
		if out.Summary.Requests > 0 {
			m.RequestShare = math.Round((float64(m.Requests)/float64(out.Summary.Requests))*10000) / 10000
		}
		if out.Summary.TotalTokens > 0 {
			m.TokenShare = math.Round((float64(m.TotalTokens)/float64(out.Summary.TotalTokens))*10000) / 10000
		}
		out.Models = append(out.Models, m)
	}
	if err := modelRows.Err(); err != nil {
		return AdminAnalytics{}, fmt.Errorf("iterate model analytics: %w", err)
	}

	trafficRows, err := s.readerDB.QueryContext(ctx, `
		SELECT traffic_type, COUNT(*) AS reqs
		FROM request_logs
		WHERE created_at >= ?
		GROUP BY traffic_type
		ORDER BY reqs DESC
	`, sinceUnix)
	if err != nil {
		return AdminAnalytics{}, fmt.Errorf("query traffic analytics: %w", err)
	}
	defer func() { _ = trafficRows.Close() }()

	for trafficRows.Next() {
		var t TrafficUsageStat
		if err := trafficRows.Scan(&t.TrafficType, &t.Requests); err != nil {
			return AdminAnalytics{}, fmt.Errorf("scan traffic analytics: %w", err)
		}
		if out.Summary.Requests > 0 {
			t.Share = math.Round((float64(t.Requests)/float64(out.Summary.Requests))*10000) / 10000
		}
		out.TrafficTypes = append(out.TrafficTypes, t)
	}
	if err := trafficRows.Err(); err != nil {
		return AdminAnalytics{}, fmt.Errorf("iterate traffic analytics: %w", err)
	}

	return out, nil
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
