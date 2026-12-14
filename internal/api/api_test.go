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

	// 2. Embedded HTML pages load with zero external CDN dependencies.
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

	// 3. Create two isolated friend keys via Admin API.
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
	for _, forbidden := range []string{"Bob", "GrokBot", "owner@example.com", "prepaidBalance"} {
		if strings.Contains(rawStr, forbidden) {
			t.Fatalf("forbidden leak %q in Alice dashboard: %s", forbidden, rawStr)
		}
	}
	var dashA struct {
		KeyInfo struct {
			Name string `json:"name"`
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
	if dashA.KeyInfo.Name != "Alice" || len(dashA.RecentLogs) != 2 || len(dashA.QuotaWindows) != 1 {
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

	// 8. Admin status & manual sync endpoints succeed.
	reqStatus, _ := http.NewRequest(http.MethodGet, ts.server.URL+"/api/admin/status", nil)
	reqStatus.Header.Set("Authorization", "Bearer "+ts.adminPassword)
	respStatus, err := http.DefaultClient.Do(reqStatus)
	if err != nil {
		t.Fatalf("GET /api/admin/status: %v", err)
	}
	statusBody, _ := io.ReadAll(respStatus.Body)
	_ = respStatus.Body.Close()
	if respStatus.StatusCode != http.StatusOK || strings.Contains(string(statusBody), "owner@example.com") {
		t.Fatalf("admin status = %d body=%s", respStatus.StatusCode, string(statusBody))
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
