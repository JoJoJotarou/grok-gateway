package store

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"math/big"
	"strings"
	"time"
)

const (
	keyPrefixLiteral = "sk-gsk-"
	keyRandomLength  = 32
	keyAlphabet      = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"
)

// APIKey represents a virtual API key stored in SQLite (without plaintext secret).
type APIKey struct {
	ID         int64  `json:"id"`
	Name       string `json:"name"`
	KeyPrefix  string `json:"key_prefix"`
	Status     string `json:"status"`
	CreatedAt  int64  `json:"created_at"`
	LastUsedAt int64  `json:"last_used_at"`
	ExpiresAt  int64  `json:"expires_at"` // 0 means never expires
}

// AdminKeySummary combines APIKey metadata with cumulative usage totals for /api/admin/keys.
type AdminKeySummary struct {
	APIKey
	TotalRequests int64 `json:"total_requests"`
	TotalTokens   int64 `json:"total_tokens"`
}

func (s *Store) loadKeyCache(ctx context.Context) error {
	rows, err := s.readerDB.QueryContext(ctx, `
		SELECT id, name, key_prefix, key_hash, status, created_at, last_used_at, expires_at
		FROM api_keys
	`)
	if err != nil {
		return fmt.Errorf("query api_keys: %w", err)
	}
	defer func() { _ = rows.Close() }()

	byHash := make(map[string]APIKey)
	hashByID := make(map[int64]string)
	for rows.Next() {
		var k APIKey
		var hash string
		if err := rows.Scan(&k.ID, &k.Name, &k.KeyPrefix, &hash, &k.Status, &k.CreatedAt, &k.LastUsedAt, &k.ExpiresAt); err != nil {
			return fmt.Errorf("scan api_key: %w", err)
		}
		byHash[hash] = k
		hashByID[k.ID] = hash
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("iterate api_keys: %w", err)
	}

	s.keyMu.Lock()
	s.keysByHash = byHash
	s.hashByID = hashByID
	s.keyMu.Unlock()
	return nil
}

// CreateKey creates a permanent (non-expiring) virtual API key.
func (s *Store) CreateKey(ctx context.Context, name string) (string, APIKey, error) {
	return s.CreateKeyWithExpiry(ctx, name, 0)
}

// CreateKeyWithExpiry generates a cryptographically random virtual API key with an optional
// Unix expiration timestamp (0 = never expires), stores only its SHA-256 hash, updates the hot cache,
// and returns the one-time raw key alongside stored metadata.
func (s *Store) CreateKeyWithExpiry(ctx context.Context, name string, expiresAt int64) (string, APIKey, error) {
	trimmedName := strings.TrimSpace(name)
	if trimmedName == "" {
		return "", APIKey{}, errors.New("key name is required")
	}
	if expiresAt < 0 {
		return "", APIKey{}, errors.New("expires_at cannot be negative")
	}

	rawKey, err := generateRawKey()
	if err != nil {
		return "", APIKey{}, fmt.Errorf("generate raw key: %w", err)
	}
	keyHash := hashKey(rawKey)
	keyPrefix := formatKeyPrefix(rawKey)
	now := time.Now().Unix()

	res, err := s.writerDB.ExecContext(ctx, `
		INSERT INTO api_keys (name, key_prefix, key_hash, status, created_at, last_used_at, expires_at)
		VALUES (?, ?, ?, ?, ?, 0, ?)
	`, trimmedName, keyPrefix, keyHash, KeyStatusActive, now, expiresAt)
	if err != nil {
		return "", APIKey{}, fmt.Errorf("insert api_key: %w", err)
	}

	id, err := res.LastInsertId()
	if err != nil {
		return "", APIKey{}, fmt.Errorf("last insert id: %w", err)
	}

	key := APIKey{
		ID:         id,
		Name:       trimmedName,
		KeyPrefix:  keyPrefix,
		Status:     KeyStatusActive,
		CreatedAt:  now,
		LastUsedAt: 0,
		ExpiresAt:  expiresAt,
	}

	s.keyMu.Lock()
	s.keysByHash[keyHash] = key
	s.hashByID[id] = keyHash
	s.keyMu.Unlock()

	return rawKey, key, nil
}

// Authenticate validates a raw virtual key against the in-memory hot cache with zero disk I/O,
// enforcing both active status and optional expiration timestamp.
func (s *Store) Authenticate(rawKey string) (APIKey, bool) {
	if rawKey == "" {
		return APIKey{}, false
	}
	keyHash := hashKey(rawKey)

	s.keyMu.RLock()
	key, ok := s.keysByHash[keyHash]
	s.keyMu.RUnlock()
	if !ok || key.Status != KeyStatusActive {
		return APIKey{}, false
	}

	now := time.Now().Unix()
	if key.ExpiresAt > 0 && now >= key.ExpiresAt {
		return APIKey{}, false
	}

	s.dirtyMu.Lock()
	if now > s.dirtyLastUsed[key.ID] {
		s.dirtyLastUsed[key.ID] = now
	}
	s.dirtyMu.Unlock()

	key.LastUsedAt = now
	return key, true
}

// UpdateKey updates a key's status, name, and/or expiration in SQLite and synchronously updates the hot cache.
func (s *Store) UpdateKey(ctx context.Context, id int64, status, name *string, expiresAt *int64) (APIKey, error) {
	if status != nil && *status != KeyStatusActive && *status != KeyStatusRevoked {
		return APIKey{}, fmt.Errorf("invalid key status %q", *status)
	}
	if name != nil && strings.TrimSpace(*name) == "" {
		return APIKey{}, errors.New("key name cannot be empty")
	}
	if expiresAt != nil && *expiresAt < 0 {
		return APIKey{}, errors.New("expires_at cannot be negative")
	}

	var current APIKey
	var keyHash string
	err := s.writerDB.QueryRowContext(ctx, `
		SELECT id, name, key_prefix, key_hash, status, created_at, last_used_at, expires_at
		FROM api_keys
		WHERE id = ?
	`, id).Scan(&current.ID, &current.Name, &current.KeyPrefix, &keyHash, &current.Status, &current.CreatedAt, &current.LastUsedAt, &current.ExpiresAt)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return APIKey{}, ErrNotFound
		}
		return APIKey{}, fmt.Errorf("select api_key: %w", err)
	}

	if status != nil {
		current.Status = *status
	}
	if name != nil {
		current.Name = strings.TrimSpace(*name)
	}
	if expiresAt != nil {
		current.ExpiresAt = *expiresAt
	}

	if _, err := s.writerDB.ExecContext(ctx, `
		UPDATE api_keys SET status = ?, name = ?, expires_at = ? WHERE id = ?
	`, current.Status, current.Name, current.ExpiresAt, id); err != nil {
		return APIKey{}, fmt.Errorf("update api_key: %w", err)
	}

	s.keyMu.Lock()
	s.keysByHash[keyHash] = current
	s.hashByID[id] = keyHash
	s.keyMu.Unlock()

	return current, nil
}

// DeleteKey permanently deletes a virtual API key and its associated request logs atomically,
// and immediately evicts the key from the in-memory auth cache.
func (s *Store) DeleteKey(ctx context.Context, id int64) error {
	// Drain queued logs first so an in-flight async insert cannot race the FK deletion.
	if err := s.Flush(ctx); err != nil {
		return fmt.Errorf("flush pending logs before delete: %w", err)
	}

	tx, err := s.writerDB.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin delete key tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	if _, err := tx.ExecContext(ctx, `DELETE FROM request_logs WHERE key_id = ?`, id); err != nil {
		return fmt.Errorf("delete key request_logs: %w", err)
	}
	res, err := tx.ExecContext(ctx, `DELETE FROM api_keys WHERE id = ?`, id)
	if err != nil {
		return fmt.Errorf("delete api_key: %w", err)
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("delete api_key rows affected: %w", err)
	}
	if affected == 0 {
		return ErrNotFound
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit delete key tx: %w", err)
	}

	s.keyMu.Lock()
	if keyHash, ok := s.hashByID[id]; ok {
		delete(s.keysByHash, keyHash)
		delete(s.hashByID, id)
	}
	s.keyMu.Unlock()

	s.dirtyMu.Lock()
	delete(s.dirtyLastUsed, id)
	s.dirtyMu.Unlock()

	return nil
}

// ListKeysWithStats returns all keys along with cumulative request counts, token totals,
// and freshest in-memory last_used_at timestamps.
func (s *Store) ListKeysWithStats(ctx context.Context) ([]AdminKeySummary, error) {
	rows, err := s.readerDB.QueryContext(ctx, `
		SELECT
			k.id,
			k.name,
			k.key_prefix,
			k.status,
			k.created_at,
			k.last_used_at,
			k.expires_at,
			COUNT(l.id) AS total_requests,
			COALESCE(SUM(l.uncached_input_tokens + l.cached_input_tokens + l.output_tokens), 0) AS total_tokens
		FROM api_keys k
		LEFT JOIN request_logs l ON l.key_id = k.id
		GROUP BY k.id
		ORDER BY k.created_at DESC, k.id DESC
	`)
	if err != nil {
		return nil, fmt.Errorf("list keys with stats: %w", err)
	}
	defer func() { _ = rows.Close() }()

	s.dirtyMu.Lock()
	dirtySnapshot := make(map[int64]int64, len(s.dirtyLastUsed))
	for k, v := range s.dirtyLastUsed {
		dirtySnapshot[k] = v
	}
	s.dirtyMu.Unlock()

	out := make([]AdminKeySummary, 0)
	for rows.Next() {
		var item AdminKeySummary
		if err := rows.Scan(
			&item.ID,
			&item.Name,
			&item.KeyPrefix,
			&item.Status,
			&item.CreatedAt,
			&item.LastUsedAt,
			&item.ExpiresAt,
			&item.TotalRequests,
			&item.TotalTokens,
		); err != nil {
			return nil, fmt.Errorf("scan admin key summary: %w", err)
		}
		if ts, ok := dirtySnapshot[item.ID]; ok && ts > item.LastUsedAt {
			item.LastUsedAt = ts
		}
		out = append(out, item)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate keys with stats: %w", err)
	}
	return out, nil
}

func (s *Store) runLastUsedFlusher() {
	defer close(s.flushDone)
	ticker := time.NewTicker(lastUsedFlushInterval)
	defer ticker.Stop()

	for {
		select {
		case <-s.stopCh:
			return
		case <-ticker.C:
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			if err := s.flushLastUsed(ctx); err != nil {
				s.logger.Warn("failed to flush last_used_at batch", "err", err)
			}
			cancel()
		}
	}
}

func (s *Store) flushLastUsed(ctx context.Context) error {
	s.dirtyMu.Lock()
	if len(s.dirtyLastUsed) == 0 {
		s.dirtyMu.Unlock()
		return nil
	}
	batch := s.dirtyLastUsed
	s.dirtyLastUsed = make(map[int64]int64)
	s.dirtyMu.Unlock()

	tx, err := s.writerDB.BeginTx(ctx, nil)
	if err != nil {
		s.restoreDirty(batch)
		return fmt.Errorf("begin last_used_at tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	stmt, err := tx.PrepareContext(ctx, `
		UPDATE api_keys SET last_used_at = MAX(last_used_at, ?) WHERE id = ?
	`)
	if err != nil {
		s.restoreDirty(batch)
		return fmt.Errorf("prepare last_used_at stmt: %w", err)
	}
	defer func() { _ = stmt.Close() }()

	for id, ts := range batch {
		if _, err := stmt.ExecContext(ctx, ts, id); err != nil {
			s.restoreDirty(batch)
			return fmt.Errorf("update last_used_at key=%d: %w", id, err)
		}
	}

	if err := tx.Commit(); err != nil {
		s.restoreDirty(batch)
		return fmt.Errorf("commit last_used_at tx: %w", err)
	}

	s.keyMu.Lock()
	for id, ts := range batch {
		if h, ok := s.hashByID[id]; ok {
			if k, exists := s.keysByHash[h]; exists && ts > k.LastUsedAt {
				k.LastUsedAt = ts
				s.keysByHash[h] = k
			}
		}
	}
	s.keyMu.Unlock()

	return nil
}

func (s *Store) restoreDirty(batch map[int64]int64) {
	s.dirtyMu.Lock()
	for id, ts := range batch {
		if ts > s.dirtyLastUsed[id] {
			s.dirtyLastUsed[id] = ts
		}
	}
	s.dirtyMu.Unlock()
}

func generateRawKey() (string, error) {
	buf := make([]byte, keyRandomLength)
	maxIdx := big.NewInt(int64(len(keyAlphabet)))
	for i := range buf {
		n, err := rand.Int(rand.Reader, maxIdx)
		if err != nil {
			return "", err
		}
		buf[i] = keyAlphabet[n.Int64()]
	}
	return keyPrefixLiteral + string(buf), nil
}

func hashKey(rawKey string) string {
	sum := sha256.Sum256([]byte(rawKey))
	return hex.EncodeToString(sum[:])
}

func formatKeyPrefix(rawKey string) string {
	// e.g. "sk-gsk-a1b2...9f"
	prefixLen := len(keyPrefixLiteral) + 4
	if len(rawKey) <= prefixLen+2 {
		return rawKey
	}
	return rawKey[:prefixLen] + "..." + rawKey[len(rawKey)-2:]
}
