package quota

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"
)

const (
	defaultClientVersion    = "1.0.13"
	defaultTokenizeURL      = "https://api.x.ai/v1/tokenize-text"
	secondsIn5Hours         = 18000
	secondsIn7Days          = 604800
	maxMgmtResponseBytes    = 4 << 20
	maxAPICallResponseBytes = 16 << 20
	authIndexCacheTTL       = 5 * time.Minute
)

// ErrManagementNotConfigured indicates CLIPROXY_MGMT_SECRET is empty.
var ErrManagementNotConfigured = errors.New("management secret not configured")

// UpstreamConfig configures calls to CLIProxyAPI management endpoints.
type UpstreamConfig struct {
	CLIProxyBaseURL    string
	CLIProxyAPIKey     string
	CLIProxyMgmtSecret string
	XAIQuotaURL        string
	XAITokenizeURL     string
	XAIClientVersion   string
	HTTPClient         *http.Client
}

// Window represents a strictly sanitized quota window exposed to the user dashboard.
type Window struct {
	ID            string  `json:"id"`
	Label         string  `json:"label"`
	UsedPercent   float64 `json:"used_percent"`
	ResetsAt      int64   `json:"resets_at"`
	WindowStart   int64   `json:"window_start"`
	WindowSeconds int64   `json:"window_seconds"`
}

// AuthFileInfo holds xAI OAuth credential metadata for admin diagnostics (never includes token secrets).
type AuthFileInfo struct {
	AuthIndex string `json:"auth_index"`
	Email     string `json:"email,omitempty"`
	Label     string `json:"label,omitempty"`
	Status    string `json:"status"`
	ExpiresAt int64  `json:"expires_at,omitempty"`
}

// UpstreamStatus summarizes CLIProxyAPI health and xAI OAuth account status for /api/admin/status.
// Never exposed to the public /api/dashboard endpoint.
type UpstreamStatus struct {
	CLIProxyBaseURL   string `json:"cliproxy_base_url"`
	CLIProxyReachable bool   `json:"cliproxy_reachable"`
	ProbeLatencyMs    int64  `json:"probe_latency_ms"`
	APIKeyConfigured  bool   `json:"api_key_configured"`
	MgmtConfigured    bool   `json:"mgmt_configured"`
	XAIAuthFound      bool   `json:"xai_auth_found"`
	XAIAuthIndex      string `json:"xai_auth_index,omitempty"`
	XAIAuthEmail      string `json:"xai_auth_email,omitempty"`
	XAIAuthStatus     string `json:"xai_auth_status,omitempty"`
	XAIAuthExpiresAt  int64  `json:"xai_auth_expires_at,omitempty"`
	Error             string `json:"error,omitempty"`
}

type authIndexFlight struct {
	done chan struct{}
	idx  string
	err  error
}

// UpstreamClient communicates with CLIProxyAPI's internal management endpoints.
type UpstreamClient struct {
	baseURL       string
	apiKey        string
	mgmtSecret    string
	quotaURL      string
	tokenizeURL   string
	clientVersion string
	httpClient    *http.Client

	authCacheMu   sync.Mutex
	cachedAuthIdx string
	cachedAuthAt  time.Time
	authFlight    *authIndexFlight
}

// NewUpstreamClient creates a new CLIProxyAPI management client.
func NewUpstreamClient(cfg UpstreamConfig) *UpstreamClient {
	hc := cfg.HTTPClient
	if hc == nil {
		hc = &http.Client{Timeout: 10 * time.Second}
	}
	cv := strings.TrimSpace(cfg.XAIClientVersion)
	if cv == "" {
		cv = defaultClientVersion
	}
	tokURL := strings.TrimSpace(cfg.XAITokenizeURL)
	if tokURL == "" {
		tokURL = defaultTokenizeURL
	}
	return &UpstreamClient{
		baseURL:       strings.TrimRight(cfg.CLIProxyBaseURL, "/"),
		apiKey:        cfg.CLIProxyAPIKey,
		mgmtSecret:    cfg.CLIProxyMgmtSecret,
		quotaURL:      cfg.XAIQuotaURL,
		tokenizeURL:   tokURL,
		clientVersion: cv,
		httpClient:    hc,
	}
}

// MgmtConfigured reports whether CLIPROXY_MGMT_SECRET is set.
func (c *UpstreamClient) MgmtConfigured() bool {
	return c.mgmtSecret != ""
}

// DefaultXAIHeaders returns the standard headers required by cli-chat-proxy.grok.com.
func (c *UpstreamClient) DefaultXAIHeaders() map[string]string {
	return map[string]string{
		"Authorization":            "Bearer $TOKEN$",
		"x-xai-token-auth":         "xai-grok-cli",
		"x-grok-client-identifier": "grok-shell",
		"x-grok-client-version":    c.clientVersion,
		"User-Agent":               "xai-grok-cli",
		"Accept":                   "application/json",
	}
}

type rawAuthFile struct {
	AuthIndex   string `json:"auth_index"`
	AuthIndexCC string `json:"authIndex"`
	Provider    string `json:"provider"`
	Type        string `json:"type"`
	Email       string `json:"email"`
	Account     string `json:"account"`
	Label       string `json:"label"`
	Name        string `json:"name"`
	Status      string `json:"status"`
	Disabled    bool   `json:"disabled"`
	Unavailable bool   `json:"unavailable"`
	ExpiresAt   any    `json:"expires_at"`
	Expired     any    `json:"expired"`
}

// FindXAIAuth locates the active xAI OAuth credential in CLIProxyAPI without retaining PII.
func (c *UpstreamClient) FindXAIAuth(ctx context.Context) (AuthFileInfo, error) {
	if c.mgmtSecret == "" {
		return AuthFileInfo{}, ErrManagementNotConfigured
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+"/v0/management/auth-files", nil)
	if err != nil {
		return AuthFileInfo{}, fmt.Errorf("build auth-files request: %w", err)
	}
	req.Header.Set("Authorization", "Bearer "+c.mgmtSecret)
	req.Header.Set("Accept", "application/json")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return AuthFileInfo{}, fmt.Errorf("request auth-files: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxMgmtResponseBytes))
	if err != nil {
		return AuthFileInfo{}, fmt.Errorf("read auth-files body: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		return AuthFileInfo{}, fmt.Errorf("auth-files returned HTTP %d", resp.StatusCode)
	}

	files, err := decodeAuthFiles(body)
	if err != nil {
		return AuthFileInfo{}, fmt.Errorf("decode auth-files: %w", err)
	}

	var fallback *AuthFileInfo
	for _, f := range files {
		if !isXAIProvider(f.Provider, f.Type) {
			continue
		}
		idx := firstNonEmpty(f.AuthIndex, f.AuthIndexCC)
		if idx == "" {
			continue
		}
		status := strings.TrimSpace(f.Status)
		if status == "" {
			switch {
			case f.Disabled:
				status = "disabled"
			case f.Unavailable:
				status = "unavailable"
			default:
				status = "active"
			}
		}
		info := AuthFileInfo{
			AuthIndex: idx,
			Email:     firstNonEmpty(f.Email, f.Account),
			Label:     firstNonEmpty(f.Label, f.Name),
			Status:    status,
			ExpiresAt: parseFlexibleTimestamp(f.ExpiresAt, f.Expired),
		}
		if !f.Disabled && !f.Unavailable && !strings.EqualFold(status, "disabled") {
			return info, nil
		}
		if fallback == nil {
			cp := info
			fallback = &cp
		}
	}

	if fallback != nil {
		return *fallback, nil
	}
	return AuthFileInfo{}, errors.New("no xai auth credential found in CLIProxyAPI")
}

// APICall executes an outbound credential-authenticated request through CLIProxyAPI's management api-call route.
func (c *UpstreamClient) APICall(ctx context.Context, authIndex, method, targetURL string, headers map[string]string) (int, []byte, error) {
	return c.APICallWithBody(ctx, authIndex, method, targetURL, headers, nil)
}

// APICallWithBody executes an outbound credential-authenticated request with an optional request body
// through CLIProxyAPI's management api-call route.
func (c *UpstreamClient) APICallWithBody(ctx context.Context, authIndex, method, targetURL string, headers map[string]string, body []byte) (int, []byte, error) {
	if c.mgmtSecret == "" {
		return 0, nil, ErrManagementNotConfigured
	}
	if headers == nil {
		headers = c.DefaultXAIHeaders()
	}
	payload := map[string]any{
		"authIndex": authIndex,
		"method":    method,
		"url":       targetURL,
		"header":    headers,
	}
	if len(body) > 0 {
		payload["data"] = string(body)
	}
	rawPayload, err := json.Marshal(payload)
	if err != nil {
		return 0, nil, fmt.Errorf("marshal api-call payload: %w", err)
	}

	status, respBody, err := c.doAPICall(ctx, "/v0/management/api-call", rawPayload)
	if errors.Is(err, errMgmtRouteNotFound) {
		// Automatic compatibility fallback for newer CLIProxyAPI v8 management routes.
		status, respBody, err = c.doAPICall(ctx, "/v8/management/requests/api-call", rawPayload)
	}
	return status, respBody, err
}

func (c *UpstreamClient) cachedAuthIndex(ctx context.Context) (string, error) {
	c.authCacheMu.Lock()
	if c.cachedAuthIdx != "" && time.Since(c.cachedAuthAt) < authIndexCacheTTL {
		idx := c.cachedAuthIdx
		c.authCacheMu.Unlock()
		return idx, nil
	}
	if fl := c.authFlight; fl != nil {
		c.authCacheMu.Unlock()
		select {
		case <-fl.done:
			return fl.idx, fl.err
		case <-ctx.Done():
			return "", ctx.Err()
		}
	}
	fl := &authIndexFlight{done: make(chan struct{})}
	c.authFlight = fl
	c.authCacheMu.Unlock()

	lookupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	info, err := c.FindXAIAuth(lookupCtx)
	cancel()

	c.authCacheMu.Lock()
	if err == nil {
		c.cachedAuthIdx = info.AuthIndex
		c.cachedAuthAt = time.Now()
		fl.idx = info.AuthIndex
	} else {
		fl.err = err
	}
	c.authFlight = nil
	close(fl.done)
	c.authCacheMu.Unlock()

	return fl.idx, fl.err
}

func (c *UpstreamClient) invalidateAuthIndex(stale string) {
	c.authCacheMu.Lock()
	if c.cachedAuthIdx == stale {
		c.cachedAuthIdx = ""
		c.cachedAuthAt = time.Time{}
	}
	c.authCacheMu.Unlock()
}

// TokenizeText bridges POST /v1/tokenize-text to xAI's tokenize-text API via CLIProxyAPI's
// management api-call route using the bound xAI OAuth credential ($TOKEN$).
func (c *UpstreamClient) TokenizeText(ctx context.Context, rawBody []byte) (int, []byte, error) {
	if c.mgmtSecret == "" {
		return 0, nil, ErrManagementNotConfigured
	}
	authIdx, err := c.cachedAuthIndex(ctx)
	if err != nil {
		return 0, nil, err
	}

	headers := map[string]string{
		"Authorization": "Bearer $TOKEN$",
		"Content-Type":  "application/json",
		"Accept":        "application/json",
		"User-Agent":    "xai-grok-cli",
	}

	status, body, err := c.APICallWithBody(ctx, authIdx, http.MethodPost, c.tokenizeURL, headers, rawBody)
	if err != nil {
		return 0, nil, err
	}
	if status == http.StatusUnauthorized || status == http.StatusForbidden {
		c.invalidateAuthIndex(authIdx)
		if refreshedIdx, refErr := c.cachedAuthIndex(ctx); refErr == nil && refreshedIdx != "" && refreshedIdx != authIdx {
			return c.APICallWithBody(ctx, refreshedIdx, http.MethodPost, c.tokenizeURL, headers, rawBody)
		}
	}
	return status, body, nil
}

var errMgmtRouteNotFound = errors.New("management route not found")

func (c *UpstreamClient) doAPICall(ctx context.Context, route string, rawPayload []byte) (int, []byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+route, bytes.NewReader(rawPayload))
	if err != nil {
		return 0, nil, fmt.Errorf("build api-call request: %w", err)
	}
	req.Header.Set("Authorization", "Bearer "+c.mgmtSecret)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return 0, nil, fmt.Errorf("request api-call: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	respBody, err := io.ReadAll(io.LimitReader(resp.Body, maxAPICallResponseBytes))
	if err != nil {
		return 0, nil, fmt.Errorf("read api-call body: %w", err)
	}
	if resp.StatusCode == http.StatusNotFound {
		return 0, nil, errMgmtRouteNotFound
	}
	if resp.StatusCode != http.StatusOK {
		return 0, nil, fmt.Errorf("management api-call returned HTTP %d", resp.StatusCode)
	}

	var envelope struct {
		StatusCode int    `json:"status_code"`
		Body       string `json:"body"`
	}
	if err := json.Unmarshal(respBody, &envelope); err != nil {
		return 0, nil, fmt.Errorf("decode api-call envelope: %w", err)
	}
	return envelope.StatusCode, []byte(envelope.Body), nil
}

// FetchQuota queries the configured xAI billing endpoint via CLIProxyAPI and returns sanitized windows.
func (c *UpstreamClient) FetchQuota(ctx context.Context) ([]Window, error) {
	auth, err := c.FindXAIAuth(ctx)
	if err != nil {
		return nil, err
	}
	statusCode, body, err := c.APICall(ctx, auth.AuthIndex, http.MethodGet, c.quotaURL, c.DefaultXAIHeaders())
	if err != nil {
		return nil, err
	}
	if statusCode != http.StatusOK {
		return nil, fmt.Errorf("upstream quota endpoint returned HTTP %d", statusCode)
	}
	return ParseQuotaPayload(body)
}

// CheckStatus probes CLIProxyAPI reachability, latency, and xAI OAuth account details for /api/admin/status.
func (c *UpstreamClient) CheckStatus(ctx context.Context) UpstreamStatus {
	start := time.Now()
	st := UpstreamStatus{
		CLIProxyBaseURL:  c.baseURL,
		APIKeyConfigured: c.apiKey != "",
		MgmtConfigured:   c.mgmtSecret != "",
	}
	if c.mgmtSecret != "" {
		auth, err := c.FindXAIAuth(ctx)
		if err == nil {
			st.CLIProxyReachable = true
			st.ProbeLatencyMs = time.Since(start).Milliseconds()
			st.XAIAuthFound = true
			st.XAIAuthIndex = auth.AuthIndex
			st.XAIAuthEmail = firstNonEmpty(auth.Email, auth.Label)
			st.XAIAuthStatus = auth.Status
			st.XAIAuthExpiresAt = auth.ExpiresAt
			return st
		}
		st.Error = err.Error()
	}

	// Probe /v1/models reachability when management secret is unset or auth-files failed.
	probeStart := time.Now()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+"/v1/models", nil)
	if err != nil {
		if st.Error == "" {
			st.Error = err.Error()
		}
		return st
	}
	if c.apiKey != "" {
		req.Header.Set("Authorization", "Bearer "+c.apiKey)
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		if st.Error == "" {
			st.Error = err.Error()
		}
		return st
	}
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	st.ProbeLatencyMs = time.Since(probeStart).Milliseconds()
	st.CLIProxyReachable = resp.StatusCode >= 200 && resp.StatusCode < 500
	return st
}

// ParseQuotaPayload extracts sanitized SuperGrok / Grok Build quota windows from xAI billing JSON,
// handling Proto3 zero-value omission and strictly stripping GrokChat/GrokBot pools and PII/financial fields.
func ParseQuotaPayload(body []byte) ([]Window, error) {
	var raw struct {
		Config *struct {
			CreditUsagePercent *float64 `json:"creditUsagePercent"`
			CurrentPeriod      *struct {
				Type  string `json:"type"`
				Start string `json:"start"`
				End   string `json:"end"`
			} `json:"currentPeriod"`
			BillingPeriodStart string `json:"billingPeriodStart"`
			BillingPeriodEnd   string `json:"billingPeriodEnd"`
			ProductUsage       []struct {
				Product      string   `json:"product"`
				UsagePercent *float64 `json:"usagePercent"`
				UsedPercent  *float64 `json:"used_percent"`
			} `json:"productUsage"`
			Windows []rawWindowItem `json:"windows"`
		} `json:"config"`
		Windows []rawWindowItem `json:"windows"`
	}

	if err := json.Unmarshal(body, &raw); err != nil {
		return nil, fmt.Errorf("parse quota payload: %w", err)
	}

	byID := make(map[string]Window)

	// 1. Parse optional explicit multi-window entries (e.g., 5h rolling window), stripping GrokBot/GrokChat.
	var extraWindows []rawWindowItem
	if raw.Config != nil {
		extraWindows = append(extraWindows, raw.Config.Windows...)
	}
	extraWindows = append(extraWindows, raw.Windows...)
	for _, rw := range extraWindows {
		if isExcludedPool(rw.ID) || isExcludedPool(rw.Label) || isExcludedPool(rw.Pool) {
			continue
		}
		w, ok := normalizeRawWindow(rw)
		if ok {
			byID[w.ID] = w
		}
	}

	// 2. Parse primary Grok Build / SuperGrok billing period (supports Proto3 zero-omission).
	if raw.Config != nil {
		var periodType, startStr, endStr string
		if raw.Config.CurrentPeriod != nil {
			periodType = raw.Config.CurrentPeriod.Type
			startStr = raw.Config.CurrentPeriod.Start
			endStr = raw.Config.CurrentPeriod.End
		}
		if startStr == "" {
			startStr = raw.Config.BillingPeriodStart
		}
		if endStr == "" {
			endStr = raw.Config.BillingPeriodEnd
		}

		startTime, errStart := parseISO8601(startStr)
		endTime, errEnd := parseISO8601(endStr)
		if errEnd == nil {
			usedPct := 0.0
			if raw.Config.CreditUsagePercent != nil {
				usedPct = *raw.Config.CreditUsagePercent
			} else {
				// Fallback to GrokBuild slice in productUsage if creditUsagePercent was omitted.
				for _, pu := range raw.Config.ProductUsage {
					if isExcludedPool(pu.Product) {
						continue
					}
					if strings.Contains(strings.ToLower(pu.Product), "build") {
						if pu.UsagePercent != nil {
							usedPct = *pu.UsagePercent
							break
						}
						if pu.UsedPercent != nil {
							usedPct = *pu.UsedPercent
							break
						}
					}
				}
			}

			id, label, defaultDur := classifyPeriod(periodType, startTime, endTime, errStart == nil)
			winSec := defaultDur
			winStart := endTime.Unix() - defaultDur
			if errStart == nil && endTime.After(startTime) {
				winStart = startTime.Unix()
				winSec = endTime.Unix() - startTime.Unix()
			}

			byID[id] = Window{
				ID:            id,
				Label:         label,
				UsedPercent:   clampPercent(usedPct),
				ResetsAt:      endTime.Unix(),
				WindowStart:   winStart,
				WindowSeconds: winSec,
			}
		}
	}

	if len(byID) == 0 {
		return nil, errors.New("no valid quota window found in upstream payload")
	}

	windows := make([]Window, 0, len(byID))
	for _, w := range byID {
		windows = append(windows, w)
	}
	sort.Slice(windows, func(i, j int) bool {
		if windows[i].WindowSeconds != windows[j].WindowSeconds {
			return windows[i].WindowSeconds < windows[j].WindowSeconds
		}
		return windows[i].ID < windows[j].ID
	})
	return windows, nil
}

type rawWindowItem struct {
	ID            string   `json:"id"`
	Pool          string   `json:"pool"`
	Label         string   `json:"label"`
	UsedPercent   *float64 `json:"used_percent"`
	UsagePercent  *float64 `json:"usagePercent"`
	ResetsAt      int64    `json:"resets_at"`
	WindowStart   int64    `json:"window_start"`
	WindowSeconds int64    `json:"window_seconds"`
}

func normalizeRawWindow(rw rawWindowItem) (Window, bool) {
	if rw.ResetsAt <= 0 {
		return Window{}, false
	}
	id := strings.ToLower(strings.TrimSpace(rw.ID))
	if id == "" {
		if rw.WindowSeconds > 0 && rw.WindowSeconds <= secondsIn5Hours+3600 {
			id = "5h"
		} else {
			id = "7d"
		}
	}
	winSec := rw.WindowSeconds
	if winSec <= 0 {
		if id == "5h" {
			winSec = secondsIn5Hours
		} else {
			winSec = secondsIn7Days
		}
	}
	winStart := rw.WindowStart
	if winStart <= 0 {
		winStart = rw.ResetsAt - winSec
	}
	label := strings.TrimSpace(rw.Label)
	if label == "" {
		if id == "5h" {
			label = "5H 滚动限额"
		} else {
			label = "每周 SuperGrok 限额"
		}
	}
	pct := 0.0
	if rw.UsedPercent != nil {
		pct = *rw.UsedPercent
	} else if rw.UsagePercent != nil {
		pct = *rw.UsagePercent
	}
	return Window{
		ID:            id,
		Label:         label,
		UsedPercent:   clampPercent(pct),
		ResetsAt:      rw.ResetsAt,
		WindowStart:   winStart,
		WindowSeconds: winSec,
	}, true
}

func classifyPeriod(periodType string, start, end time.Time, hasStart bool) (id, label string, defaultSeconds int64) {
	pt := strings.ToUpper(periodType)
	if strings.Contains(pt, "5H") || strings.Contains(pt, "HOURLY") || (hasStart && end.Sub(start) <= 6*time.Hour) {
		return "5h", "5H 滚动限额", secondsIn5Hours
	}
	return "7d", "每周 SuperGrok 限额", secondsIn7Days
}

func isExcludedPool(name string) bool {
	if name == "" {
		return false
	}
	normalized := strings.NewReplacer(" ", "", "_", "", "-", "").Replace(strings.ToLower(name))
	return strings.Contains(normalized, "grokbot") || strings.Contains(normalized, "grokchat")
}

func clampPercent(v float64) float64 {
	if math.IsNaN(v) || math.IsInf(v, 0) || v < 0 {
		return 0
	}
	if v > 100 {
		return 100
	}
	return math.Round(v*10) / 10
}

func decodeAuthFiles(body []byte) ([]rawAuthFile, error) {
	trimmed := bytes.TrimSpace(body)
	if len(trimmed) > 0 && trimmed[0] == '[' {
		var list []rawAuthFile
		if err := json.Unmarshal(trimmed, &list); err != nil {
			return nil, err
		}
		return list, nil
	}
	var wrapped struct {
		Files []rawAuthFile `json:"files"`
		Data  []rawAuthFile `json:"data"`
	}
	if err := json.Unmarshal(trimmed, &wrapped); err != nil {
		return nil, err
	}
	if len(wrapped.Files) > 0 {
		return wrapped.Files, nil
	}
	return wrapped.Data, nil
}

func isXAIProvider(provider, typ string) bool {
	return strings.EqualFold(strings.TrimSpace(provider), "xai") ||
		strings.EqualFold(strings.TrimSpace(typ), "xai")
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if s := strings.TrimSpace(v); s != "" {
			return s
		}
	}
	return ""
}

func parseISO8601(raw string) (time.Time, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return time.Time{}, errors.New("empty timestamp")
	}
	if t, err := time.Parse(time.RFC3339Nano, s); err == nil {
		return t, nil
	}
	return time.Parse(time.RFC3339, s)
}

func parseFlexibleTimestamp(vals ...any) int64 {
	for _, v := range vals {
		switch t := v.(type) {
		case float64:
			if t > 0 {
				return int64(t)
			}
		case string:
			if parsed, err := parseISO8601(t); err == nil {
				return parsed.Unix()
			}
		}
	}
	return 0
}
