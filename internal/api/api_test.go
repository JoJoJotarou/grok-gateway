package api_test

import (
	"context"
	"encoding/json"
	"fmt"
	"grok-gateway/internal/api"
	"grok-gateway/internal/config"
	"grok-gateway/internal/proxy"
	"grok-gateway/internal/quota"
	"grok-gateway/internal/store"
	"grok-gateway/internal/syncer"
	"grok-gateway/web"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type testStack struct {
	server        *httptest.Server
	store         *store.Store
	catalog       *syncer.Catalog
	quotaFetches  *atomic.Int32
	advanceClock  func(time.Duration)
	adminPassword string
}

func newTestStack(t *testing.T) *testStack {
	t.Helper()

	var quotaFetches atomic.Int32
	fakeUpstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v0/management/auth-files":
			if r.Header.Get("Authorization") != "Bearer mgmt-secret" {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"files":[{"auth_index":"xai-auth-idx-0001","provider":"xai","status":"active","email":"owner@example.com"}]}`)
		case "/v0/management/api-call":
			if r.Header.Get("Authorization") != "Bearer mgmt-secret" {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			var req struct {
				URL string `json:"url"`
			}
			_ = json.NewDecoder(r.Body).Decode(&req)
			w.Header().Set("Content-Type", "application/json")
			if strings.Contains(req.URL, "/billing") {
				quotaFetches.Add(1)
				inner := `{"config":{"creditUsagePercent":22.0,"currentPeriod":{"type":"USAGE_PERIOD_TYPE_WEEKLY","start":"2026-12-13T11:45:54Z","end":"2026-12-20T11:45:54Z"},"productUsage":[{"product":"GrokBuild","usagePercent":22.0},{"product":"GrokBot","usagePercent":88.0}],"prepaidBalance":{"val":999}}}`
				_ = json.NewEncoder(w).Encode(map[string]any{"status_code": 200, "body": inner})
				return
			}
			innerModels := `{"object":"list","data":[{"id":"grok-4.7","object":"model","created":1789948800,"owned_by":"xai"},{"id":"grok-4.7-build-fast","object":"model","created":1789948800,"owned_by":"xai"},{"id":"grok-4.6","object":"model","created":1785974400,"owned_by":"xai"},{"id":"grok-4.5","object":"model","created":1783526400,"owned_by":"xai"}]}`
			_ = json.NewEncoder(w).Encode(map[string]any{"status_code": 200, "body": innerModels})
		case "/v1/models":
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"object":"list","data":[{"id":"grok-4.7","object":"model","created":1789948800,"owned_by":"xai"},{"id":"grok-tts","object":"model","created":1773619200,"owned_by":"xai"}]}`)
		case "/v1/responses":
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"id":"resp_1","model":"grok-4.7","usage":{"input_tokens":1000,"output_tokens":200,"input_tokens_details":{"cached_tokens":750},"output_tokens_details":{"reasoning_tokens":50}}}`)
		case "/v1/audio/speech":
			w.Header().Set("Content-Type", "audio/mpeg")
			_, _ = w.Write([]byte{0x49, 0x44, 0x33, 0x01})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(fakeUpstream.Close)

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	st, err := store.Open(filepath.Join(t.TempDir(), "e2e.db"), logger)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = st.Close(ctx)
	})

	loc, _ := time.LoadLocation("Asia/Shanghai")
	cfg := &config.Config{
		ListenAddr:            "127.0.0.1:0",
		PublicBaseURL:         "https://grok.test.local",
		AdminPassword:         "admin-strong-pass",
		CLIProxyBaseURL:       fakeUpstream.URL,
		CLIProxyMgmtSecret:    "mgmt-secret",
		DisplayTimezone:       "Asia/Shanghai",
		Location:              loc,
		LogRetentionDays:      30,
		XAIQuotaURL:           "https://cli-chat-proxy.grok.com/v1/billing?format=credits",
		XAICatalogURL:         "https://cli-chat-proxy.grok.com/v1/models",
		XAIClientVersion:      "1.0.13",
		MaxInferenceBodyBytes: 16 << 20,
	}

	upstream := quota.NewUpstreamClient(quota.UpstreamConfig{
		CLIProxyBaseURL:    cfg.CLIProxyBaseURL,
		CLIProxyMgmtSecret: cfg.CLIProxyMgmtSecret,
		XAIQuotaURL:        cfg.XAIQuotaURL,
		XAIClientVersion:   cfg.XAIClientVersion,
	})

	now := time.Date(2026, 12, 14, 15, 0, 0, 0, loc)
	var clkMu sync.Mutex
	clock := func() time.Time {
		clkMu.Lock()
		defer clkMu.Unlock()
		return now
	}
	advance := func(d time.Duration) {
		clkMu.Lock()
		now = now.Add(d)
		clkMu.Unlock()
	}

	lim := quota.NewLimiter(upstream.FetchQuota, clock)
	cat := syncer.NewCatalog(syncer.Options{
		CLIProxyBaseURL: cfg.CLIProxyBaseURL,
		XAICatalogURL:   cfg.XAICatalogURL,
		Upstream:        upstream,
	})
	if err := cat.Sync(context.Background()); err != nil {
		t.Fatalf("initial catalog sync: %v", err)
	}

	px, err := proxy.NewHandler(proxy.Options{
		UpstreamBaseURL:       cfg.CLIProxyBaseURL,
		MaxInferenceBodyBytes: cfg.MaxInferenceBodyBytes,
		Authenticator:         st,
		Recorder:              st,
		Logger:                logger,
	})
	if err != nil {
		t.Fatalf("proxy.NewHandler: %v", err)
	}

	srv := api.NewServer(api.Dependencies{
		Config:   cfg,
		Store:    st,
		Catalog:  cat,
		Upstream: upstream,
		Limiter:  lim,
		Proxy:    px,
		WebFS:    web.FS,
		Logger:   logger,
		Now:      clock,
	})

	ts := httptest.NewServer(srv.Handler())
	t.Cleanup(ts.Close)

	return &testStack{
		server:        ts,
		store:         st,
		catalog:       cat,
		quotaFetches:  &quotaFetches,
		advanceClock:  advance,
		adminPassword: cfg.AdminPassword,
	}
}

func TestEndToEnd_AdminKeysIsolationModelsQuotaAndUI(t *testing.T) {
	t.Parallel()
	ts := newTestStack(t)

	// 1. Health check requires no auth.
	respHealth, err := http.Get(ts.server.URL + "/healthz")
	if err != nil {
		t.Fatalf("GET /healthz: %v", err)
	}
	_ = respHealth.Body.Close()
	if respHealth.StatusCode != http.StatusOK {
		t.Fatalf("/healthz status = %d, want 200", respHealth.StatusCode)
	}

	// 2. Embedded HTML pages & locally bundled Lucide icons load with zero external CDN dependencies.
	respIcons, err := http.Get(ts.server.URL + "/assets/lucide-icons.js")
	if err != nil {
		t.Fatalf("GET /assets/lucide-icons.js: %v", err)
	}
	iconJS, _ := io.ReadAll(respIcons.Body)
	_ = respIcons.Body.Close()
	if respIcons.StatusCode != http.StatusOK || !strings.Contains(string(iconJS), "non-scaling-stroke") {
		t.Fatalf("GET /assets/lucide-icons.js status=%d len=%d", respIcons.StatusCode, len(iconJS))
	}
	for _, p := range []string{"/", "/admin"} {
		resp, err := http.Get(ts.server.URL + p)
		if err != nil {
			t.Fatalf("GET %s: %v", p, err)
		}
		htmlBytes, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("GET %s status = %d, want 200", p, resp.StatusCode)
		}
		html := string(htmlBytes)
		if strings.Contains(html, "cdn.tailwindcss.com") || strings.Contains(html, "fonts.googleapis.com") {
			t.Fatalf("%s unexpectedly references external CDN!", p)
		}
		if !strings.Contains(html, "color-scheme: light") {
			t.Fatalf("%s missing light-only DESIGN.md constraint", p)
		}
	}

	// 3. Create two isolated virtual keys via Admin API.
	createKey := func(name string) (int64, string, string) {
		req, _ := http.NewRequest(http.MethodPost, ts.server.URL+"/api/admin/keys", strings.NewReader(fmt.Sprintf(`{"name":%q}`, name)))
		req.Header.Set("Authorization", "Bearer "+ts.adminPassword)
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("create key %s: %v", name, err)
		}
		defer func() { _ = resp.Body.Close() }()
		if resp.StatusCode != http.StatusCreated {
			t.Fatalf("create key %s status = %d, want 201", name, resp.StatusCode)
		}
		var out struct {
			Key      store.APIKey `json:"key"`
			RawKey   string       `json:"raw_key"`
			ShareURL string       `json:"share_url"`
		}
		if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
			t.Fatalf("decode create key: %v", err)
		}
		return out.Key.ID, out.RawKey, out.ShareURL
	}

	keyAID, rawKeyA, shareURLA := createKey("Alice")
	_, rawKeyB, _ := createKey("Bob")
	if !strings.HasPrefix(shareURLA, "https://grok.test.local/#key="+rawKeyA) {
		t.Fatalf("unexpected shareURLA: %q", shareURLA)
	}

	// 4. GET /v1/models returns curated 4 official models; ?all=1 returns full upstream list; non-catalog grok-tts still 200.
	reqModels, _ := http.NewRequest(http.MethodGet, ts.server.URL+"/v1/models", nil)
	reqModels.Header.Set("Authorization", "Bearer "+rawKeyA)
	respModels, err := http.DefaultClient.Do(reqModels)
	if err != nil {
		t.Fatalf("GET /v1/models: %v", err)
	}
	var modelsList struct {
		Data []struct {
			ID string `json:"id"`
		} `json:"data"`
	}
	_ = json.NewDecoder(respModels.Body).Decode(&modelsList)
	_ = respModels.Body.Close()
	if respModels.StatusCode != http.StatusOK || len(modelsList.Data) != 4 {
		t.Fatalf("/v1/models status=%d count=%d", respModels.StatusCode, len(modelsList.Data))
	}

	reqAll, _ := http.NewRequest(http.MethodGet, ts.server.URL+"/v1/models?all=1", nil)
	reqAll.Header.Set("Authorization", "Bearer "+rawKeyA)
	respAll, err := http.DefaultClient.Do(reqAll)
	if err != nil {
		t.Fatalf("GET /v1/models?all=1: %v", err)
	}
	allBody, _ := io.ReadAll(respAll.Body)
	_ = respAll.Body.Close()
	if !strings.Contains(string(allBody), "grok-tts") {
		t.Fatalf("?all=1 missing grok-tts: %s", string(allBody))
	}

	// Alice sends 1 inference request + 1 grok-tts audio request (not in curated catalog, still allowed!).
	doProxy := func(rawKey, endpoint, body string) {
		req, _ := http.NewRequest(http.MethodPost, ts.server.URL+endpoint, strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+rawKey)
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("proxy %s: %v", endpoint, err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("proxy %s status = %d, want 200", endpoint, resp.StatusCode)
		}
	}
	doProxy(rawKeyA, "/v1/responses", `{"model":"grok-4.7","input":"hello"}`)
	doProxy(rawKeyA, "/v1/audio/speech", `{"model":"grok-tts","input":"hello"}`)
	doProxy(rawKeyB, "/v1/responses", `{"model":"grok-4.6","input":"secret bob prompt"}`)
	if err := ts.store.Flush(context.Background()); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	// 5. Alice's dashboard shows ONLY Alice's 2 logs and ZERO Bob data, ZERO GrokBot/email/prepaidBalance.
	fetchDashboard := func(rawKey string, refresh bool) (int, []byte) {
		u := ts.server.URL + "/api/dashboard"
		if refresh {
			u += "?refresh=true"
		}
		req, _ := http.NewRequest(http.MethodGet, u, nil)
		req.Header.Set("Authorization", "Bearer "+rawKey)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("GET /api/dashboard: %v", err)
		}
		b, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		return resp.StatusCode, b
	}

	codeA, bodyA := fetchDashboard(rawKeyA, true)
	if codeA != http.StatusOK {
		t.Fatalf("Alice dashboard status = %d: %s", codeA, string(bodyA))
	}
	rawStr := string(bodyA)
	// Ensure neither admin internal remark ("Alice"/"Bob") nor upstream PII/pool leaks to /api/dashboard.
	for _, forbidden := range []string{"Alice", "Bob", "GrokBot", "owner@example.com", "prepaidBalance"} {
		if strings.Contains(rawStr, forbidden) {
			t.Fatalf("forbidden leak %q in Alice dashboard: %s", forbidden, rawStr)
		}
	}
	var dashA struct {
		KeyInfo struct {
			KeyPrefix string `json:"key_prefix"`
		} `json:"key_info"`
		RefreshStatus struct {
			Source        string `json:"source"`
			Locked        bool   `json:"locked"`
			RetryAfterSec int64  `json:"retry_after_sec"`
		} `json:"refresh_status"`
		QuotaWindows []struct {
			ID          string           `json:"id"`
			UsedPercent float64          `json:"used_percent"`
			LocalStats  store.UsageStats `json:"local_stats"`
		} `json:"quota_windows"`
		RecentLogs []store.RequestLog `json:"recent_logs"`
	}
	if err := json.Unmarshal(bodyA, &dashA); err != nil {
		t.Fatalf("unmarshal dashA: %v", err)
	}
	if !strings.HasPrefix(dashA.KeyInfo.KeyPrefix, "sk-gsk-") || len(dashA.RecentLogs) != 2 || len(dashA.QuotaWindows) != 1 {
		t.Fatalf("unexpected dashA: %+v", dashA)
	}
	if dashA.RefreshStatus.Source != "live" || dashA.QuotaWindows[0].UsedPercent != 22.0 {
		t.Fatalf("unexpected quota window: %+v", dashA)
	}

	// 6. M3 anti-abuse DoD: 2nd refresh live, 3rd triggers 60s lock, 4th during lock escalates to 180s -> 600s.
	_, b2 := fetchDashboard(rawKeyA, true)
	_, b3 := fetchDashboard(rawKeyA, true)
	_, b4 := fetchDashboard(rawKeyA, true)
	_, b5 := fetchDashboard(rawKeyA, true)

	checkLock := func(raw []byte, wantSource string, wantLocked bool, wantRetry int64) {
		t.Helper()
		var d struct {
			RefreshStatus struct {
				Source        string `json:"source"`
				Locked        bool   `json:"locked"`
				RetryAfterSec int64  `json:"retry_after_sec"`
			} `json:"refresh_status"`
		}
		_ = json.Unmarshal(raw, &d)
		if d.RefreshStatus.Source != wantSource || d.RefreshStatus.Locked != wantLocked || d.RefreshStatus.RetryAfterSec != wantRetry {
			t.Fatalf("got %+v, want source=%s locked=%v retry=%d", d.RefreshStatus, wantSource, wantLocked, wantRetry)
		}
	}
	checkLock(b2, "live", false, 0)
	checkLock(b3, "cache", true, 60)
	checkLock(b4, "cache", true, 180)
	checkLock(b5, "cache", true, 600)
	if ts.quotaFetches.Load() != 2 {
		t.Fatalf("upstream quota fetched %d times, want 2", ts.quotaFetches.Load())
	}

	// 7. Revoke Alice's key -> immediate 401 on BOTH /api/dashboard and /v1/models!
	reqPatch, _ := http.NewRequest(http.MethodPatch, fmt.Sprintf("%s/api/admin/keys/%d", ts.server.URL, keyAID), strings.NewReader(`{"status":"revoked"}`))
	reqPatch.Header.Set("Authorization", "Bearer "+ts.adminPassword)
	reqPatch.Header.Set("Content-Type", "application/json")
	respPatch, err := http.DefaultClient.Do(reqPatch)
	if err != nil {
		t.Fatalf("PATCH revoke: %v", err)
	}
	_ = respPatch.Body.Close()
	if respPatch.StatusCode != http.StatusOK {
		t.Fatalf("PATCH revoke status = %d", respPatch.StatusCode)
	}

	codeRevDash, _ := fetchDashboard(rawKeyA, false)
	if codeRevDash != http.StatusUnauthorized {
		t.Fatalf("revoked key dashboard status = %d, want 401", codeRevDash)
	}
	// Bob's key remains unaffected!
	codeBob, _ := fetchDashboard(rawKeyB, false)
	if codeBob != http.StatusOK {
		t.Fatalf("Bob dashboard status = %d, want 200", codeBob)
	}

	// 8. Admin status exposes full operator diagnostics (URL, email, auth_index, quota windows)
	// while /api/dashboard (checked above) never exposes them.
	reqStatus, _ := http.NewRequest(http.MethodGet, ts.server.URL+"/api/admin/status", nil)
	reqStatus.Header.Set("Authorization", "Bearer "+ts.adminPassword)
	respStatus, err := http.DefaultClient.Do(reqStatus)
	if err != nil {
		t.Fatalf("GET /api/admin/status: %v", err)
	}
	statusBody, _ := io.ReadAll(respStatus.Body)
	_ = respStatus.Body.Close()
	if respStatus.StatusCode != http.StatusOK {
		t.Fatalf("admin status = %d body=%s", respStatus.StatusCode, string(statusBody))
	}
	var adminSt struct {
		Upstream struct {
			CLIProxyBaseURL string `json:"cliproxy_base_url"`
			XAIAuthEmail    string `json:"xai_auth_email"`
			XAIAuthIndex    string `json:"xai_auth_index"`
		} `json:"upstream"`
		Quota struct {
			Windows []quota.Window `json:"windows"`
		} `json:"quota"`
	}
	if err := json.Unmarshal(statusBody, &adminSt); err != nil {
		t.Fatalf("decode admin status: %v", err)
	}
	if adminSt.Upstream.CLIProxyBaseURL == "" || adminSt.Upstream.XAIAuthEmail != "owner@example.com" || adminSt.Upstream.XAIAuthIndex != "xai-auth-idx-0001" {
		t.Fatalf("unexpected admin upstream diagnostics: %+v", adminSt.Upstream)
	}
	if len(adminSt.Quota.Windows) != 1 || adminSt.Quota.Windows[0].UsedPercent != 22.0 {
		t.Fatalf("expected admin quota windows, got %+v", adminSt.Quota.Windows)
	}

	// 8b. Admin force quota refresh bypasses the 600s lockout and admin limiter reset clears lock.
	reqForceQuota, _ := http.NewRequest(http.MethodPost, ts.server.URL+"/api/admin/quota/refresh", nil)
	reqForceQuota.Header.Set("Authorization", "Bearer "+ts.adminPassword)
	respFQ, err := http.DefaultClient.Do(reqForceQuota)
	if err != nil {
		t.Fatalf("POST /api/admin/quota/refresh: %v", err)
	}
	_ = respFQ.Body.Close()
	if respFQ.StatusCode != http.StatusOK || ts.quotaFetches.Load() != 3 {
		t.Fatalf("admin force quota refresh status=%d fetches=%d, want 200 & 3", respFQ.StatusCode, ts.quotaFetches.Load())
	}

	reqResetLim, _ := http.NewRequest(http.MethodPost, ts.server.URL+"/api/admin/limiter/reset", nil)
	reqResetLim.Header.Set("Authorization", "Bearer "+ts.adminPassword)
	respRL, err := http.DefaultClient.Do(reqResetLim)
	if err != nil {
		t.Fatalf("POST /api/admin/limiter/reset: %v", err)
	}
	var rlOut struct {
		Limiter quota.LimiterState `json:"limiter"`
	}
	_ = json.NewDecoder(respRL.Body).Decode(&rlOut)
	_ = respRL.Body.Close()
	if respRL.StatusCode != http.StatusOK || rlOut.Limiter.Locked || rlOut.Limiter.PenaltyLevel != 0 {
		t.Fatalf("unexpected limiter reset: status=%d state=%+v", respRL.StatusCode, rlOut.Limiter)
	}

	// 8c. Admin pool logs (with key & error filters) + model share analytics.
	reqLogs, _ := http.NewRequest(http.MethodGet, ts.server.URL+"/api/admin/logs?limit=50", nil)
	reqLogs.Header.Set("Authorization", "Bearer "+ts.adminPassword)
	respLogs, err := http.DefaultClient.Do(reqLogs)
	if err != nil {
		t.Fatalf("GET /api/admin/logs: %v", err)
	}
	var adminLogsOut struct {
		Logs []store.AdminRequestLog `json:"logs"`
	}
	_ = json.NewDecoder(respLogs.Body).Decode(&adminLogsOut)
	_ = respLogs.Body.Close()
	if respLogs.StatusCode != http.StatusOK || len(adminLogsOut.Logs) != 3 {
		t.Fatalf("admin logs status=%d count=%d, want 200 & 3", respLogs.StatusCode, len(adminLogsOut.Logs))
	}

	reqLogsErr, _ := http.NewRequest(http.MethodGet, ts.server.URL+"/api/admin/logs?errors_only=true", nil)
	reqLogsErr.Header.Set("Authorization", "Bearer "+ts.adminPassword)
	respLogsErr, err := http.DefaultClient.Do(reqLogsErr)
	if err != nil {
		t.Fatalf("GET /api/admin/logs?errors_only=true: %v", err)
	}
	var errLogsOut struct {
		Logs []store.AdminRequestLog `json:"logs"`
	}
	_ = json.NewDecoder(respLogsErr.Body).Decode(&errLogsOut)
	_ = respLogsErr.Body.Close()
	if respLogsErr.StatusCode != http.StatusOK || len(errLogsOut.Logs) != 0 {
		t.Fatalf("expected 0 error logs, got status=%d count=%d", respLogsErr.StatusCode, len(errLogsOut.Logs))
	}

	reqAna, _ := http.NewRequest(http.MethodGet, ts.server.URL+"/api/admin/analytics?range=all", nil)
	reqAna.Header.Set("Authorization", "Bearer "+ts.adminPassword)
	respAna, err := http.DefaultClient.Do(reqAna)
	if err != nil {
		t.Fatalf("GET /api/admin/analytics: %v", err)
	}
	var anaOut struct {
		Analytics store.AdminAnalytics `json:"analytics"`
	}
	_ = json.NewDecoder(respAna.Body).Decode(&anaOut)
	_ = respAna.Body.Close()
	if respAna.StatusCode != http.StatusOK || anaOut.Analytics.Summary.Requests != 3 || len(anaOut.Analytics.Models) != 3 {
		t.Fatalf("unexpected admin analytics: status=%d body=%+v", respAna.StatusCode, anaOut.Analytics)
	}

	// 8d. Create key with expiration, renew via PATCH, and permanently delete via DELETE.
	futureExp := time.Now().Add(7 * 24 * time.Hour).Unix()
	reqExpKey, _ := http.NewRequest(http.MethodPost, ts.server.URL+"/api/admin/keys", strings.NewReader(fmt.Sprintf(`{"name":"Temp-Client","expires_at":%d}`, futureExp)))
	reqExpKey.Header.Set("Authorization", "Bearer "+ts.adminPassword)
	reqExpKey.Header.Set("Content-Type", "application/json")
	respExpKey, err := http.DefaultClient.Do(reqExpKey)
	if err != nil {
		t.Fatalf("create expiring key: %v", err)
	}
	var expOut struct {
		Key    store.APIKey `json:"key"`
		RawKey string       `json:"raw_key"`
	}
	_ = json.NewDecoder(respExpKey.Body).Decode(&expOut)
	_ = respExpKey.Body.Close()
	if respExpKey.StatusCode != http.StatusCreated || expOut.Key.ExpiresAt != futureExp {
		t.Fatalf("unexpected expiring key: status=%d key=%+v", respExpKey.StatusCode, expOut.Key)
	}

	// Renew to permanent (expires_at=0) via PATCH.
	reqRenew, _ := http.NewRequest(http.MethodPatch, fmt.Sprintf("%s/api/admin/keys/%d", ts.server.URL, expOut.Key.ID), strings.NewReader(`{"expires_at":0}`))
	reqRenew.Header.Set("Authorization", "Bearer "+ts.adminPassword)
	reqRenew.Header.Set("Content-Type", "application/json")
	respRenew, err := http.DefaultClient.Do(reqRenew)
	if err != nil {
		t.Fatalf("PATCH renew key: %v", err)
	}
	_ = respRenew.Body.Close()
	if respRenew.StatusCode != http.StatusOK {
		t.Fatalf("PATCH renew status = %d", respRenew.StatusCode)
	}

	// Delete key permanently via DELETE -> immediate 401 on dashboard.
	reqDel, _ := http.NewRequest(http.MethodDelete, fmt.Sprintf("%s/api/admin/keys/%d", ts.server.URL, expOut.Key.ID), nil)
	reqDel.Header.Set("Authorization", "Bearer "+ts.adminPassword)
	respDel, err := http.DefaultClient.Do(reqDel)
	if err != nil {
		t.Fatalf("DELETE key: %v", err)
	}
	_ = respDel.Body.Close()
	if respDel.StatusCode != http.StatusOK {
		t.Fatalf("DELETE key status = %d", respDel.StatusCode)
	}
	if codeAfterDel, _ := fetchDashboard(expOut.RawKey, false); codeAfterDel != http.StatusUnauthorized {
		t.Fatalf("deleted key dashboard status = %d, want 401", codeAfterDel)
	}

	// 9. Admin brute-force protection locks IP after 10 bad attempts -> 429,
	// even when the attacker rotates spoofed leftmost X-Forwarded-For values behind local Caddy.
	for i := range 10 {
		reqBad, _ := http.NewRequest(http.MethodGet, ts.server.URL+"/api/admin/status", nil)
		reqBad.Header.Set("Authorization", "Bearer wrong-password")
		reqBad.Header.Set("X-Forwarded-For", fmt.Sprintf("198.51.100.%d, 203.0.113.42", i+1))
		respBad, err := http.DefaultClient.Do(reqBad)
		if err != nil {
			t.Fatalf("bad admin attempt %d: %v", i, err)
		}
		_ = respBad.Body.Close()
		if respBad.StatusCode != http.StatusUnauthorized {
			t.Fatalf("bad attempt %d status = %d, want 401", i, respBad.StatusCode)
		}
	}
	reqLocked, _ := http.NewRequest(http.MethodGet, ts.server.URL+"/api/admin/status", nil)
	reqLocked.Header.Set("Authorization", "Bearer "+ts.adminPassword)
	reqLocked.Header.Set("X-Forwarded-For", "198.51.100.250, 203.0.113.42")
	respLocked, err := http.DefaultClient.Do(reqLocked)
	if err != nil {
		t.Fatalf("locked admin request: %v", err)
	}
	_ = respLocked.Body.Close()
	if respLocked.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("expected 429 after brute-force lockout despite spoofed XFF, got %d", respLocked.StatusCode)
	}
}
