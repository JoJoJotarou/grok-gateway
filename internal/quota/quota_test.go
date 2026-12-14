package quota_test

import (
	"context"
	"encoding/json"
	"errors"
	"grok-gateway/internal/quota"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestParseQuotaPayload_Proto3ZeroOmissionAndPrivacyStripping(t *testing.T) {
	t.Parallel()

	t.Run("Proto3 zero-omission weekly payload normalizes to 0 percent", func(t *testing.T) {
		t.Parallel()
		sample := `{"config":{"currentPeriod":{"type":"USAGE_PERIOD_TYPE_WEEKLY","start":"2026-12-13T11:45:54.717358+00:00","end":"2026-12-20T11:45:54.717358+00:00"},"onDemandCap":{"val":0},"onDemandUsed":{"val":0},"isUnifiedBillingUser":true,"prepaidBalance":{"val":0},"topUpMethod":"TOP_UP_METHOD_SAVED_PAYMENT_METHOD","billingPeriodStart":"2026-12-13T11:45:54.717358+00:00","billingPeriodEnd":"2026-12-20T11:45:54.717358+00:00"}}`

		windows, err := quota.ParseQuotaPayload([]byte(sample))
		if err != nil {
			t.Fatalf("ParseQuotaPayload: %v", err)
		}
		if len(windows) != 1 {
			t.Fatalf("len(windows) = %d, want 1: %+v", len(windows), windows)
		}
		w := windows[0]
		if w.ID != "7d" {
			t.Fatalf("ID = %q, want 7d", w.ID)
		}
		if w.UsedPercent != 0 {
			t.Fatalf("UsedPercent = %v, want 0", w.UsedPercent)
		}
		if w.WindowSeconds != 604800 {
			t.Fatalf("WindowSeconds = %d, want 604800", w.WindowSeconds)
		}
		if w.ResetsAt-w.WindowStart != 604800 {
			t.Fatalf("resets_at - window_start = %d, want 604800", w.ResetsAt-w.WindowStart)
		}

		// Ensure serialized output contains ZERO financial/PII leakage.
		rawJSON, _ := json.Marshal(windows)
		s := string(rawJSON)
		for _, forbidden := range []string{"onDemand", "prepaid", "topUp", "GrokBot", "GrokChat", "gmail"} {
			if strings.Contains(s, forbidden) {
				t.Fatalf("forbidden field %q leaked in quota output: %s", forbidden, s)
			}
		}
	})

	t.Run("active usage with 5h + 7d and GrokBot pool stripped", func(t *testing.T) {
		t.Parallel()
		sample := `{
			"email": "secret@example.com",
			"user_id": "usr_12345",
			"config": {
				"creditUsagePercent": 34.5,
				"currentPeriod": {
					"type": "USAGE_PERIOD_TYPE_WEEKLY",
					"start": "2026-12-13T11:45:54Z",
					"end": "2026-12-20T11:45:54Z"
				},
				"productUsage": [
					{"product": "GrokBuild", "usagePercent": 32.0},
					{"product": "GrokChat", "usagePercent": 2.5},
					{"product": "GrokBot", "usagePercent": 99.0}
				],
				"windows": [
					{"id": "5h", "label": "5H 滚动限额", "used_percent": 18.0, "resets_at": 1797200000, "window_seconds": 18000},
					{"id": "grok_bot_5h", "label": "Grok Bot", "used_percent": 90.0, "resets_at": 1797200000, "window_seconds": 18000}
				]
			}
		}`

		windows, err := quota.ParseQuotaPayload([]byte(sample))
		if err != nil {
			t.Fatalf("ParseQuotaPayload: %v", err)
		}
		if len(windows) != 2 {
			t.Fatalf("len(windows) = %d, want 2 (5h + 7d): %+v", len(windows), windows)
		}
		if windows[0].ID != "5h" || windows[0].UsedPercent != 18.0 {
			t.Fatalf("unexpected 5h window: %+v", windows[0])
		}
		if windows[1].ID != "7d" || windows[1].UsedPercent != 34.5 {
			t.Fatalf("unexpected 7d window: %+v", windows[1])
		}
		rawJSON, _ := json.Marshal(windows)
		for _, forbidden := range []string{"secret@example.com", "usr_12345", "Grok Bot", "grok_bot", "GrokChat"} {
			if strings.Contains(string(rawJSON), forbidden) {
				t.Fatalf("privacy/pool leak %q in %s", forbidden, string(rawJSON))
			}
		}
	})
}

func TestUpstreamClient_ManagementAuthFilesAndAPICall(t *testing.T) {
	t.Parallel()

	fakeCPA := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer mgmt-secret-123" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		switch r.URL.Path {
		case "/v0/management/auth-files":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"files":[{"auth_index":"xai-auth-idx-0001","provider":"xai","status":"active","email":"hidden@example.com","expires_at":1800000000}]}`))
		case "/v0/management/api-call":
			var req struct {
				AuthIndex string            `json:"authIndex"`
				Method    string            `json:"method"`
				URL       string            `json:"url"`
				Header    map[string]string `json:"header"`
			}
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			if req.AuthIndex != "xai-auth-idx-0001" || req.Header["Authorization"] != "Bearer $TOKEN$" || req.Header["x-xai-token-auth"] != "xai-grok-cli" {
				t.Errorf("unexpected api-call payload: %+v", req)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			inner := `{"config":{"creditUsagePercent":12.5,"currentPeriod":{"type":"USAGE_PERIOD_TYPE_WEEKLY","start":"2026-12-13T11:45:54Z","end":"2026-12-20T11:45:54Z"}}}`
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"status_code": 200,
				"header":      map[string][]string{"Content-Type": {"application/json"}},
				"body":        inner,
			})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer fakeCPA.Close()

	client := quota.NewUpstreamClient(quota.UpstreamConfig{
		CLIProxyBaseURL:    fakeCPA.URL,
		CLIProxyMgmtSecret: "mgmt-secret-123",
		XAIQuotaURL:        "https://cli-chat-proxy.grok.com/v1/billing?format=credits",
		XAIClientVersion:   "1.0.13",
	})

	windows, err := client.FetchQuota(context.Background())
	if err != nil {
		t.Fatalf("FetchQuota: %v", err)
	}
	if len(windows) != 1 || windows[0].ID != "7d" || windows[0].UsedPercent != 12.5 {
		t.Fatalf("unexpected windows: %+v", windows)
	}

	status := client.CheckStatus(context.Background())
	if !status.CLIProxyReachable || !status.XAIAuthFound || status.XAIAuthStatus != "active" {
		t.Fatalf("unexpected status: %+v", status)
	}
	if status.CLIProxyBaseURL != fakeCPA.URL || status.XAIAuthIndex != "xai-auth-idx-0001" || status.XAIAuthEmail != "hidden@example.com" {
		t.Fatalf("expected admin diagnostics (url/index/email), got %+v", status)
	}
}

func TestLimiter_LooseThenTightEscalationUnlockReplenishAndSingleflight(t *testing.T) {
	t.Parallel()

	now := time.Unix(1_765_700_000, 0)
	var mu sync.Mutex
	clock := func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return now
	}
	advance := func(d time.Duration) {
		mu.Lock()
		now = now.Add(d)
		mu.Unlock()
	}

	var fetchCount atomic.Int32
	var failNext atomic.Bool
	fetcher := func(_ context.Context) ([]quota.Window, error) {
		n := fetchCount.Add(1)
		if failNext.Load() {
			return nil, errors.New("upstream 502")
		}
		return []quota.Window{{
			ID:            "7d",
			Label:         "每周 SuperGrok 限额",
			UsedPercent:   float64(n),
			ResetsAt:      1_766_300_000,
			WindowStart:   1_765_695_200,
			WindowSeconds: 604800,
		}}, nil
	}

	lim := quota.NewLimiter(fetcher, clock)

	// Refresh #1 (tokens: 2.0 -> 1.0) -> live.
	r1 := lim.Get(context.Background(), true)
	if r1.Source != "live" || r1.Locked || fetchCount.Load() != 1 {
		t.Fatalf("r1 = %+v, fetches=%d", r1, fetchCount.Load())
	}

	// Normal load within 60s returns cache without spending token.
	advance(30 * time.Second)
	rCache := lim.Get(context.Background(), false)
	if rCache.Source != "cache" || rCache.Locked || fetchCount.Load() != 1 {
		t.Fatalf("rCache = %+v, fetches=%d", rCache, fetchCount.Load())
	}

	// Refresh #2 (tokens: ~1.1 -> ~0.1) -> live.
	r2 := lim.Get(context.Background(), true)
	if r2.Source != "live" || r2.Locked || fetchCount.Load() != 2 {
		t.Fatalf("r2 = %+v, fetches=%d", r2, fetchCount.Load())
	}

	// Refresh #3 immediately (tokens < 1.0) -> Level 1 lock 60s, NO upstream call.
	r3 := lim.Get(context.Background(), true)
	if r3.Source != "cache" || !r3.Locked || r3.RetryAfterSec != 60 || fetchCount.Load() != 2 {
		t.Fatalf("r3 = %+v, fetches=%d", r3, fetchCount.Load())
	}

	// Forced refresh during lock escalates Level 1 -> Level 2 (180s).
	advance(10 * time.Second)
	r4 := lim.Get(context.Background(), true)
	if !r4.Locked || r4.RetryAfterSec != 180 || fetchCount.Load() != 2 {
		t.Fatalf("r4 = %+v, fetches=%d", r4, fetchCount.Load())
	}

	// Forced refresh during lock again escalates Level 2 -> Level 3 (600s cap).
	advance(5 * time.Second)
	r5 := lim.Get(context.Background(), true)
	if !r5.Locked || r5.RetryAfterSec != 600 || fetchCount.Load() != 2 {
		t.Fatalf("r5 = %+v, fetches=%d", r5, fetchCount.Load())
	}

	// Normal load (refresh=false) during lock does NOT escalate or reset lock timer.
	advance(100 * time.Second)
	r6 := lim.Get(context.Background(), false)
	if !r6.Locked || r6.RetryAfterSec != 500 || fetchCount.Load() != 2 {
		t.Fatalf("r6 = %+v, fetches=%d", r6, fetchCount.Load())
	}

	// Patiently wait until cooldown expires (500s + 1s): unlock replenishes 1.0 token so next click SUCCEEDS!
	advance(501 * time.Second)
	r7 := lim.Get(context.Background(), true)
	if r7.Source != "live" || r7.Locked || fetchCount.Load() != 3 {
		t.Fatalf("expected live refresh right after cooldown expiry, got r7=%+v fetches=%d", r7, fetchCount.Load())
	}

	// Wait > 10 minutes clean after unlock -> penalty_level resets to 0 (next exhaustion locks at 60s, not 600s!).
	advance(11 * time.Minute)
	_ = lim.Get(context.Background(), true) // spends token 2->1
	_ = lim.Get(context.Background(), true) // spends token 1->0
	rReset := lim.Get(context.Background(), true)
	if !rReset.Locked || rReset.RetryAfterSec != 60 {
		t.Fatalf("expected penalty reset to Level 1 (60s), got %+v", rReset)
	}

	// Upstream failure preserves old cache and does NOT trigger lock penalty.
	advance(61 * time.Second)
	failNext.Store(true)
	rFail := lim.Get(context.Background(), true)
	if rFail.Locked || rFail.UpstreamError == "" || len(rFail.Windows) != 1 {
		t.Fatalf("expected graceful degradation preserving cache, got %+v", rFail)
	}

	// Admin ForceRefresh bypasses active cooldown locks, and ResetCooldown clears lockout immediately.
	failNext.Store(false)
	_ = lim.Get(context.Background(), true)
	_ = lim.Get(context.Background(), true)
	lockedRes := lim.Get(context.Background(), true)
	if !lockedRes.Locked {
		t.Fatalf("expected limiter to be locked before admin ForceRefresh test: %+v", lockedRes)
	}
	beforeForce := fetchCount.Load()
	forced := lim.ForceRefresh(context.Background())
	if forced.Source != "live" || fetchCount.Load() != beforeForce+1 {
		t.Fatalf("expected ForceRefresh to bypass lock, got %+v", forced)
	}
	lim.ResetCooldown()
	if st := lim.State(); st.Locked || st.PenaltyLevel != 0 || st.Tokens != 2.0 {
		t.Fatalf("expected ResetCooldown to clear lock & restore tokens, got %+v", st)
	}
}

func TestLimiter_SingleflightDedupesConcurrentUpstreamCalls(t *testing.T) {
	t.Parallel()

	var calls atomic.Int32
	release := make(chan struct{})
	started := make(chan struct{}, 1)

	fetcher := func(_ context.Context) ([]quota.Window, error) {
		calls.Add(1)
		select {
		case started <- struct{}{}:
		default:
		}
		<-release
		return []quota.Window{{ID: "7d", UsedPercent: 25}}, nil
	}

	lim := quota.NewLimiter(fetcher, time.Now)

	var wg sync.WaitGroup
	results := make([]quota.Result, 5)
	for i := range 5 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			results[idx] = lim.Get(context.Background(), true)
		}(i)
	}

	<-started
	time.Sleep(25 * time.Millisecond)
	close(release)
	wg.Wait()

	if calls.Load() != 1 {
		t.Fatalf("expected exactly 1 upstream fetch via singleflight, got %d", calls.Load())
	}
	for i, res := range results {
		if len(res.Windows) != 1 || res.Windows[0].UsedPercent != 25 {
			t.Fatalf("result[%d] = %+v", i, res)
		}
	}
}

func TestUpstreamClient_TokenizeTextBridgeAndAuthIndexCaching(t *testing.T) {
	t.Parallel()

	var authFilesCalls atomic.Int32
	var apiCallHits atomic.Int32
	var activeIdx atomic.Value
	activeIdx.Store("xai-auth-v1")

	fakeCPA := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer mgmt-secret-123" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		switch r.URL.Path {
		case "/v0/management/auth-files":
			authFilesCalls.Add(1)
			w.Header().Set("Content-Type", "application/json")
			idx := activeIdx.Load().(string)
			_, _ = w.Write([]byte(`{"files":[{"auth_index":"` + idx + `","provider":"xai","status":"active"}]}`))
		case "/v0/management/api-call":
			apiCallHits.Add(1)
			var req struct {
				AuthIndex string            `json:"authIndex"`
				Method    string            `json:"method"`
				URL       string            `json:"url"`
				Header    map[string]string `json:"header"`
				Data      string            `json:"data"`
			}
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				t.Errorf("decode api-call: %v", err)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			if req.Method != http.MethodPost || req.URL != "https://api.x.ai/v1/tokenize-text" {
				t.Errorf("unexpected api-call target: %s %s", req.Method, req.URL)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			if req.Header["Authorization"] != "Bearer $TOKEN$" {
				t.Errorf("missing $TOKEN$ placeholder header: %+v", req.Header)
			}
			wantIdx := activeIdx.Load().(string)
			if req.AuthIndex != wantIdx {
				// Simulate rotated credential returning 401 on stale cached auth_index.
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`{"status_code":401,"body":"{\"error\":\"token expired\"}"}`))
				return
			}
			if !strings.Contains(req.Data, `"hello"`) {
				t.Errorf("unexpected request data: %s", req.Data)
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"status_code":200,"body":"{\"token_ids\":[{\"token_id\":101,\"string_token\":\"hello\"}]}"}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(fakeCPA.Close)

	client := quota.NewUpstreamClient(quota.UpstreamConfig{
		CLIProxyBaseURL:    fakeCPA.URL,
		CLIProxyMgmtSecret: "mgmt-secret-123",
	})

	// 6 concurrent startup burst calls should share a single auth-files lookup.
	var wg sync.WaitGroup
	errs := make(chan error, 6)
	for range 6 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			st, body, err := client.TokenizeText(context.Background(), []byte(`{"text":"hello","model":"grok-4.6"}`))
			if err != nil {
				errs <- err
				return
			}
			if st != http.StatusOK || !strings.Contains(string(body), `"token_id":101`) {
				errs <- errors.New("unexpected tokenize response: " + string(body))
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}

	if got := authFilesCalls.Load(); got != 1 {
		t.Fatalf("expected 1 cached auth-files lookup across 6 concurrent calls, got %d", got)
	}
	if got := apiCallHits.Load(); got != 6 {
		t.Fatalf("expected 6 api-call requests, got %d", got)
	}

	// Simulate credential rotation: stale auth_index gets 401 -> invalidates cache -> retries with new index.
	activeIdx.Store("xai-auth-v2")
	st, body, err := client.TokenizeText(context.Background(), []byte(`{"text":"hello","model":"grok-4.7"}`))
	if err != nil {
		t.Fatalf("TokenizeText after rotation: %v", err)
	}
	if st != http.StatusOK || !strings.Contains(string(body), `"token_id":101`) {
		t.Fatalf("unexpected post-rotation response: status=%d body=%s", st, string(body))
	}
	if got := authFilesCalls.Load(); got != 2 {
		t.Fatalf("expected 2nd auth-files lookup after 401 invalidation, got %d", got)
	}

	// Degraded client without management secret returns ErrManagementNotConfigured.
	degraded := quota.NewUpstreamClient(quota.UpstreamConfig{CLIProxyBaseURL: fakeCPA.URL})
	if _, _, err := degraded.TokenizeText(context.Background(), []byte(`{"text":"hello"}`)); !errors.Is(err, quota.ErrManagementNotConfigured) {
		t.Fatalf("expected ErrManagementNotConfigured, got %v", err)
	}
}
