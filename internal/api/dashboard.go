package api

import (
	"grok-gateway/internal/proxy"
	"grok-gateway/internal/store"
	"grok-gateway/internal/syncer"
	"net/http"
	"strings"
	"time"
)

type dashboardKeyInfo struct {
	KeyPrefix string `json:"key_prefix"`
	ExpiresAt int64  `json:"expires_at"`
}

type dashboardRefreshStatus struct {
	Source        string `json:"source"`
	FetchedAt     int64  `json:"fetched_at"`
	Locked        bool   `json:"locked"`
	RetryAfterSec int64  `json:"retry_after_sec"`
	UpstreamError string `json:"upstream_error,omitempty"`
}

type dashboardQuotaWindow struct {
	ID          string           `json:"id"`
	Label       string           `json:"label"`
	UsedPercent float64          `json:"used_percent"`
	ResetsAt    int64            `json:"resets_at"`
	WindowStart int64            `json:"window_start"`
	LocalStats  store.UsageStats `json:"local_stats"`
}

type dashboardTodayStats struct {
	Timezone string `json:"timezone"`
	DayStart int64  `json:"day_start"`
	store.UsageStats
}

type dashboardResponse struct {
	KeyInfo         dashboardKeyInfo       `json:"key_info"`
	EndpointBaseURL string                 `json:"endpoint_base_url"`
	RefreshStatus   dashboardRefreshStatus `json:"refresh_status"`
	Models          []syncer.ModelItem     `json:"models"`
	QuotaWindows    []dashboardQuotaWindow `json:"quota_windows"`
	TodayStats      dashboardTodayStats    `json:"today_stats"`
	RecentLogs      []store.RequestLog     `json:"recent_logs"`
}

func (s *Server) handleDashboard(w http.ResponseWriter, r *http.Request) {
	rawKey, _ := proxy.ExtractVirtualKey(r)
	apiKey, ok := s.store.Authenticate(rawKey)
	if !ok {
		writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "invalid or revoked api key"})
		return
	}

	refresh := strings.EqualFold(r.URL.Query().Get("refresh"), "true") || r.URL.Query().Get("refresh") == "1"
	quotaRes := s.limiter.Get(r.Context(), refresh)

	// Per-key isolated window stats aligned to each official window start.
	windows := make([]dashboardQuotaWindow, 0, len(quotaRes.Windows))
	for _, qw := range quotaRes.Windows {
		localStats, err := s.store.AggregateKeyUsageSince(r.Context(), apiKey.ID, qw.WindowStart)
		if err != nil {
			s.logger.Error("aggregate quota window stats failed", "key_id", apiKey.ID, "window", qw.ID, "err", err)
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "failed to load statistics"})
			return
		}
		windows = append(windows, dashboardQuotaWindow{
			ID:          qw.ID,
			Label:       qw.Label,
			UsedPercent: qw.UsedPercent,
			ResetsAt:    qw.ResetsAt,
			WindowStart: qw.WindowStart,
			LocalStats:  localStats,
		})
	}

	nowInLoc := s.now().In(s.cfg.Location)
	dayStart := time.Date(nowInLoc.Year(), nowInLoc.Month(), nowInLoc.Day(), 0, 0, 0, 0, s.cfg.Location).Unix()
	todayStats, err := s.store.AggregateKeyUsageSince(r.Context(), apiKey.ID, dayStart)
	if err != nil {
		s.logger.Error("aggregate today stats failed", "key_id", apiKey.ID, "err", err)
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "failed to load today statistics"})
		return
	}

	recentLogs, err := s.store.ListRecentLogsByKey(r.Context(), apiKey.ID, 50)
	if err != nil {
		s.logger.Error("list recent logs failed", "key_id", apiKey.ID, "err", err)
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "failed to load recent logs"})
		return
	}

	models := s.catalog.Models()
	if models == nil {
		models = []syncer.ModelItem{}
	}

	resp := dashboardResponse{
		KeyInfo: dashboardKeyInfo{
			KeyPrefix: apiKey.KeyPrefix,
			ExpiresAt: apiKey.ExpiresAt,
		},
		EndpointBaseURL: s.resolvePublicBaseURL(r),
		RefreshStatus: dashboardRefreshStatus{
			Source:        quotaRes.Source,
			FetchedAt:     quotaRes.FetchedAt,
			Locked:        quotaRes.Locked,
			RetryAfterSec: quotaRes.RetryAfterSec,
			UpstreamError: quotaRes.UpstreamError,
		},
		Models:       models,
		QuotaWindows: windows,
		TodayStats: dashboardTodayStats{
			Timezone:   s.cfg.DisplayTimezone,
			DayStart:   dayStart,
			UsageStats: todayStats,
		},
		RecentLogs: recentLogs,
	}

	writeJSON(w, http.StatusOK, resp)
}
