package api

import (
	"encoding/json"
	"errors"
	"grok-gateway/internal/store"
	"io"
	"net/http"
	"strconv"
	"strings"
)

func (s *Server) handleAdminStatus(w http.ResponseWriter, r *http.Request) {
	upstreamStatus := s.upstream.CheckStatus(r.Context())
	writeJSON(w, http.StatusOK, map[string]any{
		"upstream":     upstreamStatus,
		"catalog":      s.catalog.Status(),
		"limiter":      s.limiter.State(),
		"dropped_logs": s.store.DroppedLogs(),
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
		Name string `json:"name"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, maxJSONRequestBytes)).Decode(&body); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid json request body"})
		return
	}
	if strings.TrimSpace(body.Name) == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "key name is required"})
		return
	}

	rawKey, key, err := s.store.CreateKey(r.Context(), body.Name)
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
		Status *string `json:"status"`
		Name   *string `json:"name"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, maxJSONRequestBytes)).Decode(&body); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid json request body"})
		return
	}
	if body.Status == nil && body.Name == nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "status or name must be provided"})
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

	updated, err := s.store.UpdateKey(r.Context(), id, body.Status, body.Name)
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
