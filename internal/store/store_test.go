package store_test

import (
	"context"
	"database/sql"
	"errors"
	"grok-gateway/internal/store"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	_ "modernc.org/sqlite"
)

func newTestStore(t *testing.T) (*store.Store, string) {
	t.Helper()
	dbPath := filepath.Join(t.TempDir(), "nested", "gateway.db")
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	st, err := store.Open(dbPath, logger)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := st.Close(ctx); err != nil {
			t.Errorf("store.Close: %v", err)
		}
	})
	return st, dbPath
}

func TestStore_KeyLifecycleHashOnlyAndImmediateRevocation(t *testing.T) {
	t.Parallel()
	st, dbPath := newTestStore(t)
	ctx := context.Background()

	rawKey, created, err := st.CreateKey(ctx, "Client-A")
	if err != nil {
		t.Fatalf("CreateKey: %v", err)
	}
	if !strings.HasPrefix(rawKey, "sk-gsk-") || len(rawKey) != len("sk-gsk-")+32 {
		t.Fatalf("unexpected key format: %q (len=%d)", rawKey, len(rawKey))
	}
	if created.Status != store.KeyStatusActive {
		t.Fatalf("status = %q, want active", created.Status)
	}
	if created.Name != "Client-A" {
		t.Fatalf("name = %q, want Client-A", created.Name)
	}

	// Verify raw plaintext key NEVER exists anywhere across SQLite main, WAL, or SHM files,
	// while positively proving the metadata row (key_prefix) IS present so the check is non-vacuous.
	dbAll := readSQLiteFiles(t, dbPath)
	if !strings.Contains(dbAll, created.KeyPrefix) {
		t.Fatalf("expected key_prefix %q to exist in SQLite/WAL files (test sanity check failed)", created.KeyPrefix)
	}
	if strings.Contains(dbAll, rawKey) {
		t.Fatalf("raw API key leaked into SQLite/WAL database files!")
	}

	// Authenticate active key (in-memory hot cache).
	authed, ok := st.Authenticate(rawKey)
	if !ok || authed.ID != created.ID {
		t.Fatalf("Authenticate active key failed: ok=%v authed=%+v", ok, authed)
	}

	// Invalid key rejected.
	if _, ok := st.Authenticate("sk-gsk-invalid-key-00000000000000000"); ok {
		t.Fatal("expected invalid key to fail auth")
	}

	// Revoke key -> takes effect immediately in hot cache.
	revokedStatus := store.KeyStatusRevoked
	updated, err := st.UpdateKey(ctx, created.ID, &revokedStatus, nil, nil)
	if err != nil {
		t.Fatalf("UpdateKey revoke: %v", err)
	}
	if updated.Status != store.KeyStatusRevoked {
		t.Fatalf("updated status = %q, want revoked", updated.Status)
	}
	if _, ok := st.Authenticate(rawKey); ok {
		t.Fatal("expected revoked key to immediately fail auth")
	}

	// Restore + rename key -> immediately active again.
	activeStatus := store.KeyStatusActive
	newName := "Client-A-Mac"
	restored, err := st.UpdateKey(ctx, created.ID, &activeStatus, &newName, nil)
	if err != nil {
		t.Fatalf("UpdateKey restore: %v", err)
	}
	if restored.Status != store.KeyStatusActive || restored.Name != newName {
		t.Fatalf("restored = %+v", restored)
	}
	authed2, ok := st.Authenticate(rawKey)
	if !ok || authed2.Name != newName {
		t.Fatalf("Authenticate after restore: ok=%v key=%+v", ok, authed2)
	}

	// Updating nonexistent ID returns ErrNotFound.
	if _, err := st.UpdateKey(ctx, 999999, &revokedStatus, nil, nil); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("expected ErrNotFound, got %v", err)
	}

	// Expiry enforcement: past expires_at immediately fails auth; renewing re-enables auth.
	pastExp := time.Now().Unix() - 10
	if _, err := st.UpdateKey(ctx, created.ID, nil, nil, &pastExp); err != nil {
		t.Fatalf("UpdateKey expire: %v", err)
	}
	if _, ok := st.Authenticate(rawKey); ok {
		t.Fatal("expected expired key to fail auth")
	}
	futureExp := time.Now().Unix() + 3600
	if _, err := st.UpdateKey(ctx, created.ID, nil, nil, &futureExp); err != nil {
		t.Fatalf("UpdateKey renew: %v", err)
	}
	if _, ok := st.Authenticate(rawKey); !ok {
		t.Fatal("expected renewed key to succeed auth")
	}

	// Permanent DeleteKey cleans up associated logs under FK constraints and evicts from cache.
	st.EnqueueLog(store.RequestLog{
		KeyID:       created.ID,
		CreatedAt:   time.Now().Unix(),
		Endpoint:    "/v1/responses",
		Model:       "grok-4.7",
		TrafficType: store.TrafficInference,
		StatusCode:  200,
		LatencyMs:   100,
	})
	if err := st.DeleteKey(ctx, created.ID); err != nil {
		t.Fatalf("DeleteKey: %v", err)
	}
	if _, ok := st.Authenticate(rawKey); ok {
		t.Fatal("expected deleted key to immediately fail auth")
	}
	if err := st.DeleteKey(ctx, created.ID); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("expected ErrNotFound on repeat delete, got %v", err)
	}
}

func TestStore_LogsPerKeyIsolationAggregationAndRetention(t *testing.T) {
	t.Parallel()
	st, dbPath := newTestStore(t)
	ctx := context.Background()

	_, keyA, err := st.CreateKey(ctx, "Client-A")
	if err != nil {
		t.Fatalf("CreateKey A: %v", err)
	}
	_, keyB, err := st.CreateKey(ctx, "Client-B")
	if err != nil {
		t.Fatalf("CreateKey B: %v", err)
	}

	now := time.Now().Unix()
	// Enqueue mixed logs across both keys + an expired log for keyA.
	st.EnqueueLog(store.RequestLog{
		KeyID:               keyA.ID,
		CreatedAt:           now - 35*86400, // expired (>30d)
		Endpoint:            "/v1/responses",
		Model:               "grok-4.7",
		TrafficType:         store.TrafficInference,
		StatusCode:          200,
		LatencyMs:           900,
		UncachedInputTokens: 100,
		CachedInputTokens:   900,
		OutputTokens:        200,
		ReasoningTokens:     50,
	})
	st.EnqueueLog(store.RequestLog{
		KeyID:               keyA.ID,
		CreatedAt:           now - 120,
		Endpoint:            "/v1/responses",
		Model:               "grok-4.7-build-fast",
		TrafficType:         store.TrafficInference,
		StatusCode:          200,
		LatencyMs:           1200,
		UncachedInputTokens: 300,
		CachedInputTokens:   700,
		OutputTokens:        250,
		ReasoningTokens:     80,
	})
	st.EnqueueLog(store.RequestLog{
		KeyID:               keyA.ID,
		CreatedAt:           now - 60,
		Endpoint:            "/v1/audio/speech",
		Model:               "grok-tts",
		TrafficType:         store.TrafficMedia,
		StatusCode:          200,
		LatencyMs:           450,
		UncachedInputTokens: 0,
		CachedInputTokens:   0,
		OutputTokens:        0,
		ReasoningTokens:     0,
	})
	st.EnqueueLog(store.RequestLog{
		KeyID:               keyB.ID,
		CreatedAt:           now - 30,
		Endpoint:            "/v1/chat/completions",
		Model:               "grok-4.7",
		TrafficType:         store.TrafficInference,
		StatusCode:          200,
		LatencyMs:           1500,
		UncachedInputTokens: 5000,
		CachedInputTokens:   5000,
		OutputTokens:        1000,
		ReasoningTokens:     100,
	})

	if err := st.Flush(ctx); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	// Verify WAL mode and PRAGMAs are active on SQLite.
	verifyDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("sql.Open verify: %v", err)
	}
	defer func() { _ = verifyDB.Close() }()
	var journalMode string
	if err := verifyDB.QueryRowContext(ctx, "PRAGMA journal_mode;").Scan(&journalMode); err != nil {
		t.Fatalf("PRAGMA journal_mode: %v", err)
	}
	if !strings.EqualFold(journalMode, "wal") {
		t.Fatalf("journal_mode = %q, want wal", journalMode)
	}

	// Per-key isolation: keyA stats since (now - 3600) must NOT include keyB or expired log.
	statsA, err := st.AggregateKeyUsageSince(ctx, keyA.ID, now-3600)
	if err != nil {
		t.Fatalf("AggregateKeyUsageSince A: %v", err)
	}
	if statsA.Requests != 2 {
		t.Fatalf("statsA.Requests = %d, want 2", statsA.Requests)
	}
	if statsA.UncachedInputTokens != 300 || statsA.CachedInputTokens != 700 || statsA.OutputTokens != 250 || statsA.ReasoningTokens != 80 {
		t.Fatalf("unexpected statsA tokens: %+v", statsA)
	}
	if statsA.TotalTokens != 1250 {
		t.Fatalf("statsA.TotalTokens = %d, want 1250", statsA.TotalTokens)
	}
	if statsA.CacheHitRate < 0.699 || statsA.CacheHitRate > 0.701 {
		t.Fatalf("statsA.CacheHitRate = %v, want ~0.7", statsA.CacheHitRate)
	}

	// Recent logs for keyA must NOT contain any keyB logs.
	logsA, err := st.ListRecentLogsByKey(ctx, keyA.ID, 50)
	if err != nil {
		t.Fatalf("ListRecentLogsByKey A: %v", err)
	}
	if len(logsA) != 3 {
		t.Fatalf("len(logsA) = %d, want 3", len(logsA))
	}
	for _, lg := range logsA {
		if lg.KeyID != keyA.ID {
			t.Fatalf("cross-tenant leak! got keyID=%d in keyA logs", lg.KeyID)
		}
	}

	// Cleanup expired logs (>30d) removes only the 35-day-old row.
	deleted, err := st.CleanupExpiredLogs(ctx, 30, time.Unix(now, 0))
	if err != nil {
		t.Fatalf("CleanupExpiredLogs: %v", err)
	}
	if deleted != 1 {
		t.Fatalf("deleted = %d, want 1", deleted)
	}

	// Admin summary lists both keys with accurate totals.
	adminKeys, err := st.ListKeysWithStats(ctx)
	if err != nil {
		t.Fatalf("ListKeysWithStats: %v", err)
	}
	if len(adminKeys) != 2 {
		t.Fatalf("len(adminKeys) = %d, want 2", len(adminKeys))
	}
}

func TestStore_ConcurrentAuthWritesAndReads(t *testing.T) {
	t.Parallel()
	st, _ := newTestStore(t)
	ctx := context.Background()

	rawKey, key, err := st.CreateKey(ctx, "Load-Test")
	if err != nil {
		t.Fatalf("CreateKey: %v", err)
	}

	var wg sync.WaitGroup
	for i := range 8 {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for j := range 25 {
				if _, ok := st.Authenticate(rawKey); !ok {
					t.Errorf("worker %d iter %d: Authenticate failed", worker, j)
					return
				}
				st.EnqueueLog(store.RequestLog{
					KeyID:               key.ID,
					CreatedAt:           time.Now().Unix(),
					Endpoint:            "/v1/responses",
					Model:               "grok-4.7",
					TrafficType:         store.TrafficInference,
					StatusCode:          200,
					LatencyMs:           100,
					UncachedInputTokens: 10,
					CachedInputTokens:   40,
					OutputTokens:        20,
				})
				if j%5 == 0 {
					if _, err := st.AggregateKeyUsageSince(ctx, key.ID, 0); err != nil {
						t.Errorf("concurrent read failed: %v", err)
						return
					}
				}
			}
		}(i)
	}
	wg.Wait()

	if err := st.Flush(ctx); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	stats, err := st.AggregateKeyUsageSince(ctx, key.ID, 0)
	if err != nil {
		t.Fatalf("AggregateKeyUsageSince: %v", err)
	}
	if stats.Requests != 200 {
		t.Fatalf("stats.Requests = %d, want 200", stats.Requests)
	}

	// Verify batched last_used_at persisted after flush.
	keys, err := st.ListKeysWithStats(ctx)
	if err != nil {
		t.Fatalf("ListKeysWithStats: %v", err)
	}
	if len(keys) != 1 || keys[0].LastUsedAt == 0 {
		t.Fatalf("expected LastUsedAt > 0 after auth+flush, got %+v", keys)
	}
}

func readSQLiteFiles(t *testing.T, dbPath string) string {
	t.Helper()
	var sb strings.Builder
	for _, p := range []string{dbPath, dbPath + "-wal", dbPath + "-shm"} {
		b, err := os.ReadFile(p)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			t.Fatalf("read %s: %v", p, err)
		}
		sb.Write(b)
	}
	return sb.String()
}
