package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	_ "modernc.org/sqlite"
)

const (
	KeyStatusActive  = "active"
	KeyStatusRevoked = "revoked"

	TrafficInference = "inference"
	TrafficMedia     = "media"
	TrafficWebSocket = "websocket"

	logQueueCapacity      = 512
	logBatchSize          = 32
	lastUsedFlushInterval = 60 * time.Second
	writerOpenConns       = 1
	readerOpenConns       = 4
)

// ErrNotFound is returned when a requested record does not exist.
var ErrNotFound = errors.New("record not found")

const schemaDDL = `
CREATE TABLE IF NOT EXISTS api_keys (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    name          TEXT NOT NULL,
    key_prefix    TEXT NOT NULL,
    key_hash      TEXT NOT NULL UNIQUE,
    status        TEXT NOT NULL DEFAULT 'active',
    created_at    INTEGER NOT NULL,
    last_used_at  INTEGER NOT NULL DEFAULT 0,
    expires_at    INTEGER NOT NULL DEFAULT 0
);

CREATE INDEX IF NOT EXISTS idx_api_keys_hash ON api_keys(key_hash);

CREATE TABLE IF NOT EXISTS request_logs (
    id                     INTEGER PRIMARY KEY AUTOINCREMENT,
    key_id                 INTEGER NOT NULL,
    created_at             INTEGER NOT NULL,
    endpoint               TEXT NOT NULL,
    model                  TEXT NOT NULL DEFAULT '',
    traffic_type           TEXT NOT NULL DEFAULT 'inference',
    status_code            INTEGER NOT NULL,
    latency_ms             INTEGER NOT NULL,
    uncached_input_tokens  INTEGER NOT NULL DEFAULT 0,
    cached_input_tokens    INTEGER NOT NULL DEFAULT 0,
    output_tokens          INTEGER NOT NULL DEFAULT 0,
    reasoning_tokens       INTEGER NOT NULL DEFAULT 0,
    FOREIGN KEY (key_id) REFERENCES api_keys(id)
);

CREATE INDEX IF NOT EXISTS idx_logs_created_at ON request_logs(created_at DESC);
CREATE INDEX IF NOT EXISTS idx_logs_key_created ON request_logs(key_id, created_at DESC);
`

type logCommand struct {
	entry RequestLog
	flush chan error
}

// Store owns the dual SQLite connection pools, in-memory key cache, and async log writer.
type Store struct {
	writerDB *sql.DB
	readerDB *sql.DB
	logger   *slog.Logger

	keyMu      sync.RWMutex
	keysByHash map[string]APIKey
	hashByID   map[int64]string

	dirtyMu       sync.Mutex
	dirtyLastUsed map[int64]int64

	logChMu     sync.RWMutex
	logCh       chan logCommand
	droppedLogs atomic.Uint64

	stopCh     chan struct{}
	closeOnce  sync.Once
	closed     bool
	writerDone chan struct{}
	flushDone  chan struct{}
}

// Open initializes the SQLite database (WAL dual pool), runs DDL migrations,
// warms the in-memory API key cache, and starts background writer/flusher loops.
func Open(dbPath string, logger *slog.Logger) (*Store, error) {
	if logger == nil {
		logger = slog.Default()
	}

	absPath, err := filepath.Abs(dbPath)
	if err != nil {
		return nil, fmt.Errorf("resolve db path: %w", err)
	}
	if err := os.MkdirAll(filepath.Dir(absPath), 0o750); err != nil {
		return nil, fmt.Errorf("create db directory: %w", err)
	}

	writerDSN := buildSQLiteDSN(absPath, false)
	writerDB, err := sql.Open("sqlite", writerDSN)
	if err != nil {
		return nil, fmt.Errorf("open writer db: %w", err)
	}
	writerDB.SetMaxOpenConns(writerOpenConns)
	writerDB.SetMaxIdleConns(writerOpenConns)
	writerDB.SetConnMaxLifetime(0)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if err := writerDB.PingContext(ctx); err != nil {
		_ = writerDB.Close()
		return nil, fmt.Errorf("ping writer db: %w", err)
	}
	if _, err := writerDB.ExecContext(ctx, schemaDDL); err != nil {
		_ = writerDB.Close()
		return nil, fmt.Errorf("apply schema ddl: %w", err)
	}
	if err := ensureKeyExpiresAtColumn(ctx, writerDB); err != nil {
		_ = writerDB.Close()
		return nil, fmt.Errorf("migrate api_keys.expires_at: %w", err)
	}

	readerDSN := buildSQLiteDSN(absPath, true)
	readerDB, err := sql.Open("sqlite", readerDSN)
	if err != nil {
		_ = writerDB.Close()
		return nil, fmt.Errorf("open reader db: %w", err)
	}
	readerDB.SetMaxOpenConns(readerOpenConns)
	readerDB.SetMaxIdleConns(readerOpenConns)
	readerDB.SetConnMaxLifetime(0)

	if err := readerDB.PingContext(ctx); err != nil {
		_ = readerDB.Close()
		_ = writerDB.Close()
		return nil, fmt.Errorf("ping reader db: %w", err)
	}

	s := &Store{
		writerDB:      writerDB,
		readerDB:      readerDB,
		logger:        logger,
		keysByHash:    make(map[string]APIKey),
		hashByID:      make(map[int64]string),
		dirtyLastUsed: make(map[int64]int64),
		logCh:         make(chan logCommand, logQueueCapacity),
		stopCh:        make(chan struct{}),
		writerDone:    make(chan struct{}),
		flushDone:     make(chan struct{}),
	}

	if err := s.loadKeyCache(ctx); err != nil {
		_ = readerDB.Close()
		_ = writerDB.Close()
		return nil, fmt.Errorf("warm key cache: %w", err)
	}

	go s.runLogWriter()
	go s.runLastUsedFlusher()

	return s, nil
}

func buildSQLiteDSN(absPath string, readOnly bool) string {
	q := url.Values{}
	q.Add("_pragma", "busy_timeout(5000)")
	q.Add("_pragma", "journal_mode(WAL)")
	q.Add("_pragma", "synchronous(NORMAL)")
	q.Add("_pragma", "foreign_keys(ON)")
	q.Add("_pragma", "temp_store(MEMORY)")
	q.Add("_pragma", "cache_size(-8000)")
	if readOnly {
		q.Add("_pragma", "query_only(ON)")
	}
	u := url.URL{
		Scheme:   "file",
		Path:     absPath,
		RawQuery: q.Encode(),
	}
	return u.String()
}

// Close flushes dirty last_used_at updates, drains remaining queued request logs,
// and closes both SQLite connection pools cleanly.
func (s *Store) Close(ctx context.Context) error {
	var closeErr error
	s.closeOnce.Do(func() {
		close(s.stopCh)

		select {
		case <-s.flushDone:
		case <-ctx.Done():
		}

		if err := s.flushLastUsed(ctx); err != nil {
			closeErr = errors.Join(closeErr, fmt.Errorf("final last_used_at flush: %w", err))
		}

		s.logChMu.Lock()
		s.closed = true
		close(s.logCh)
		s.logChMu.Unlock()

		select {
		case <-s.writerDone:
		case <-ctx.Done():
			closeErr = errors.Join(closeErr, fmt.Errorf("drain log writer: %w", ctx.Err()))
		}

		if err := s.readerDB.Close(); err != nil {
			closeErr = errors.Join(closeErr, fmt.Errorf("close reader db: %w", err))
		}
		if err := s.writerDB.Close(); err != nil {
			closeErr = errors.Join(closeErr, fmt.Errorf("close writer db: %w", err))
		}
	})
	return closeErr
}

// DroppedLogs returns the count of request logs dropped due to queue saturation.
func (s *Store) DroppedLogs() uint64 {
	return s.droppedLogs.Load()
}

func ensureKeyExpiresAtColumn(ctx context.Context, db *sql.DB) error {
	rows, err := db.QueryContext(ctx, `PRAGMA table_info(api_keys);`)
	if err != nil {
		return err
	}
	defer func() { _ = rows.Close() }()

	hasExpiresAt := false
	for rows.Next() {
		var cid int
		var name, colType string
		var notNull, pk int
		var dflt sql.NullString
		if err := rows.Scan(&cid, &name, &colType, &notNull, &dflt, &pk); err != nil {
			return err
		}
		if name == "expires_at" {
			hasExpiresAt = true
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if hasExpiresAt {
		return nil
	}
	_, err = db.ExecContext(ctx, `ALTER TABLE api_keys ADD COLUMN expires_at INTEGER NOT NULL DEFAULT 0;`)
	return err
}
