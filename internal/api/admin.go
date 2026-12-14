package api

import (
	"encoding/json"
	"errors"
	"grok-gateway/internal/store"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"
)

func (s *Server) handleAdminStatus(w http.ResponseWriter, r *http.Request) {
	upstreamStatus := s.upstream.CheckStatus(r.Context())

	// Show cached quota windows (and auto-populate once if cache is cold & mgmt is configured).
	quotaSnap := s.limiter.Snapshot()
	if len(quotaSnap.Windows) == 0 && s.upstream.MgmtConfigured() {
		quotaSnap = s.limiter.Get(r.Context(), false)
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"upstream": upstreamStatus,
		"catalog":  s.catalog.Status(),
		"limiter":  s.limiter.State(),
		"quota": map[string]any{
			"windows":        quotaSnap.Windows,
			"source":         quotaSnap.Source,
			"fetched_at":     quotaSnap.FetchedAt,
			"upstream_error": quotaSnap.UpstreamError,
		},
		"dropped_logs": s.store.DroppedLogs(),
	})
}

func (s *Server) handleAdminQuotaRefresh(w http.ResponseWriter, r *http.Request) {
	res := s.limiter.ForceRefresh(r.Context())
	statusCode := http.StatusOK
	if res.UpstreamError != "" && res.Source != "live" {
		statusCode = http.StatusBadGateway
	}
	writeJSON(w, statusCode, map[string]any{
		"quota": map[string]any{
			"windows":        res.Windows,
			"source":         res.Source,
			"fetched_at":     res.FetchedAt,
			"upstream_error": res.UpstreamError,
		},
		"limiter": s.limiter.State(),
	})
}

func (s *Server) handleAdminLimiterReset(w http.ResponseWriter, _ *http.Request) {
	s.limiter.ResetCooldown()
	writeJSON(w, http.StatusOK, map[string]any{
		"limiter": s.limiter.State(),
	})
}

func (s *Server) handleAdminLogs(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	var keyID int64
	if rawKeyID := strings.TrimSpace(q.Get("key_id")); rawKeyID != "" {
		parsed, err := strconv.ParseInt(rawKeyID, 10, 64)
		if err != nil || parsed < 0 {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid key_id"})
			return
		}
		keyID = parsed
	}
	errorsOnly := strings.EqualFold(q.Get("errors_only"), "true") || q.Get("errors_only") == "1"
	limit := 50
	if rawLimit := strings.TrimSpace(q.Get("limit")); rawLimit != "" {
		if parsed, err := strconv.Atoi(rawLimit); err == nil && parsed > 0 {
			limit = parsed
		}
	}

	logs, err := s.store.ListAdminRecentLogs(r.Context(), keyID, errorsOnly, limit)
	if err != nil {
		s.logger.Error("list admin logs failed", "err", err)
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "failed to load logs"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"logs": logs,
	})
}

func (s *Server) handleAdminAnalytics(w http.ResponseWriter, r *http.Request) {
	rangeKey := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("range")))
	if rangeKey == "" {
		rangeKey = "today"
	}

	nowInLoc := s.now().In(s.cfg.Location)
	var sinceUnix int64
	switch rangeKey {
	case "today":
		sinceUnix = time.Date(nowInLoc.Year(), nowInLoc.Month(), nowInLoc.Day(), 0, 0, 0, 0, s.cfg.Location).Unix()
	case "7d":
		sinceUnix = nowInLoc.Add(-7 * 24 * time.Hour).Unix()
	case "all":
		sinceUnix = 0
	default:
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "range must be today, 7d, or all"})
		return
	}

	analytics, err := s.store.GetAdminAnalytics(r.Context(), sinceUnix)
	if err != nil {
		s.logger.Error("query admin analytics failed", "range", rangeKey, "err", err)
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "failed to load analytics"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"range":     rangeKey,
		"timezone":  s.cfg.DisplayTimezone,
		"analytics": analytics,
	})
}

func (s *Server) handleAdminSync(w http.ResponseWriter, r *http.Request) {
	err := s.catalog.Sync(r.Context())
	status := s.catalog.Status()
	if err != nil {
		s.logger.Warn("manual catalog sync failed", "err", err)
		writeJSON(w, http.StatusBadGateway, map[string]any{
			"synced":  false,
			"error":   err.Error(),
			"catalog": status,
		})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"synced":  true,
		"catalog": status,
	})
}

func (s *Server) handleAdminListKeys(w http.ResponseWriter, r *http.Request) {
	keys, err := s.store.ListKeysWithStats(r.Context())
	if err != nil {
		s.logger.Error("list admin keys failed", "err", err)
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "failed to list keys"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"keys": keys,
	})
}

func (s *Server) handleAdminCreateKey(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Name      string `json:"name"`
		ExpiresAt int64  `json:"expires_at"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, maxJSONRequestBytes)).Decode(&body); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid json request body"})
		return
	}
	if strings.TrimSpace(body.Name) == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "key name is required"})
		return
	}
	if body.ExpiresAt < 0 {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "expires_at cannot be negative"})
		return
	}
	if body.ExpiresAt > 0 && body.ExpiresAt <= s.now().Unix() {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "expires_at must be in the future"})
		return
	}

	rawKey, key, err := s.store.CreateKeyWithExpiry(r.Context(), body.Name, body.ExpiresAt)
	if err != nil {
		s.logger.Error("create api key failed", "err", err)
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "failed to create key"})
		return
	}

	baseURL := s.resolvePublicBaseURL(r)
	shareURL := "/#key=" + rawKey
	if baseURL != "" {
		shareURL = baseURL + "/#key=" + rawKey
	}

	writeJSON(w, http.StatusCreated, map[string]any{
		"key":       key,
		"raw_key":   rawKey,
		"share_url": shareURL,
	})
}

func (s *Server) handleAdminUpdateKey(w http.ResponseWriter, r *http.Request) {
	idStr := r.PathValue("id")
	id, err := strconv.ParseInt(idStr, 10, 64)
	if err != nil || id <= 0 {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid key id"})
		return
	}

	var body struct {
		Status    *string `json:"status"`
		Name      *string `json:"name"`
		ExpiresAt *int64  `json:"expires_at"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, maxJSONRequestBytes)).Decode(&body); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid json request body"})
		return
	}
	if body.Status == nil && body.Name == nil && body.ExpiresAt == nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "status, name, or expires_at must be provided"})
		return
	}
	if body.Status != nil && *body.Status != store.KeyStatusActive && *body.Status != store.KeyStatusRevoked {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "status must be 'active' or 'revoked'"})
		return
	}
	if body.Name != nil && strings.TrimSpace(*body.Name) == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "name cannot be empty"})
		return
	}
	if body.ExpiresAt != nil && *body.ExpiresAt < 0 {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "expires_at cannot be negative"})
		return
	}

	updated, err := s.store.UpdateKey(r.Context(), id, body.Status, body.Name, body.ExpiresAt)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": "key not found"})
			return
		}
		s.logger.Error("update api key failed", "id", id, "err", err)
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "failed to update key"})
		return
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"key": updated,
	})
}

func (s *Server) handleAdminDeleteKey(w http.ResponseWriter, r *http.Request) {
	idStr := r.PathValue("id")
	id, err := strconv.ParseInt(idStr, 10, 64)
	if err != nil || id <= 0 {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid key id"})
		return
	}

	if err := s.store.DeleteKey(r.Context(), id); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": "key not found"})
			return
		}
		s.logger.Error("delete api key failed", "id", id, "err", err)
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "failed to delete key"})
		return
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"deleted": true,
		"id":      id,
	})
}
