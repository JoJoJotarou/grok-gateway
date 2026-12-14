package syncer_test

import (
	"context"
	"encoding/json"
	"grok-gateway/internal/quota"
	"grok-gateway/internal/syncer"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
)

func TestCatalog_PrimarySyncCachePreservationAndAllModelsPassthrough(t *testing.T) {
	t.Parallel()

	var failPrimary atomic.Bool
	fakeCPA := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v0/management/auth-files":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"files":[{"auth_index":"xai-auth-idx-0001","provider":"xai","status":"active"}]}`))
		case "/v0/management/api-call":
			if failPrimary.Load() {
				w.WriteHeader(http.StatusBadGateway)
				return
			}
			inner := `{"object":"list","data":[
				{"id":"grok-4.5","object":"model","created":1783526400,"owned_by":"xai"},
				{"id":"grok-4.7-build-fast","object":"model","created":1789948800,"owned_by":"xai"},
				{"id":"grok-4.7","object":"model","created":1789948800,"owned_by":"xai"},
				{"id":"grok-4.6","object":"model","created":1785974400,"owned_by":"xai"}
			]}`
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"status_code": 200,
				"body":        inner,
			})
		case "/v1/models":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"object":"list","data":[{"id":"grok-4.7","object":"model","created":1789948800,"owned_by":"xai"},{"id":"grok-tts","object":"model","created":1773619200,"owned_by":"xai"}]}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer fakeCPA.Close()

	upstream := quota.NewUpstreamClient(quota.UpstreamConfig{
		CLIProxyBaseURL:    fakeCPA.URL,
		CLIProxyMgmtSecret: "mgmt-secret",
		XAIClientVersion:   "1.0.13",
	})

	cat := syncer.NewCatalog(syncer.Options{
		CLIProxyBaseURL: fakeCPA.URL,
		XAICatalogURL:   "https://cli-chat-proxy.grok.com/v1/models",
		Upstream:        upstream,
	})

	if err := cat.Sync(context.Background()); err != nil {
		t.Fatalf("Sync primary: %v", err)
	}

	models := cat.Models()
	if len(models) != 4 {
		t.Fatalf("len(models) = %d, want 4: %+v", len(models), models)
	}
	// Verify frontier-first ordering and enriched display metadata.
	if models[0].ID != "grok-4.7" || models[0].DisplayName != "Grok 4.7" {
		t.Fatalf("models[0] = %+v", models[0])
	}
	if models[1].ID != "grok-4.7-build-fast" || models[1].DisplayName != "Grok 4.7 Fast" || models[1].Description == "" {
		t.Fatalf("models[1] = %+v", models[1])
	}
	if models[2].ID != "grok-4.6" || models[3].ID != "grok-4.5" {
		t.Fatalf("models[2..3] = %+v", models[2:])
	}

	// OpenAI-compatible payload preserves list format.
	var openAIList struct {
		Object string `json:"object"`
		Data   []struct {
			ID string `json:"id"`
		} `json:"data"`
	}
	if err := json.Unmarshal(cat.OpenAIListPayload(), &openAIList); err != nil {
		t.Fatalf("unmarshal OpenAIListPayload: %v", err)
	}
	if openAIList.Object != "list" || len(openAIList.Data) != 4 {
		t.Fatalf("unexpected OpenAI list payload: %+v", openAIList)
	}

	// Subsequent refresh failure preserves existing cache instead of wiping it!
	failPrimary.Store(true)
	if err := cat.Sync(context.Background()); err == nil {
		t.Fatal("expected error when primary sync fails")
	}
	if got := cat.Models(); len(got) != 4 {
		t.Fatalf("cache was overwritten on failure! got len=%d", len(got))
	}

	// ?all=1 passthrough returns full CLIProxyAPI list (including grok-tts).
	allBytes, statusCode, err := cat.FetchAllUpstreamModels(context.Background())
	if err != nil || statusCode != http.StatusOK {
		t.Fatalf("FetchAllUpstreamModels: status=%d err=%v", statusCode, err)
	}
	if string(allBytes) == "" || len(allBytes) < 20 {
		t.Fatalf("unexpected allBytes: %s", string(allBytes))
	}
}

func TestCatalog_ColdStartFallbackWithoutMgmtSecret(t *testing.T) {
	t.Parallel()

	fakeCPA := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/models" {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"object":"list","data":[{"id":"grok-4.7","object":"model","created":1789948800,"owned_by":"xai"}]}`))
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer fakeCPA.Close()

	upstream := quota.NewUpstreamClient(quota.UpstreamConfig{
		CLIProxyBaseURL: fakeCPA.URL,
	})
	cat := syncer.NewCatalog(syncer.Options{
		CLIProxyBaseURL: fakeCPA.URL,
		XAICatalogURL:   "https://cli-chat-proxy.grok.com/v1/models",
		Upstream:        upstream,
	})

	if err := cat.Sync(context.Background()); err != nil {
		t.Fatalf("cold-start fallback Sync failed: %v", err)
	}
	models := cat.Models()
	if len(models) != 1 || models[0].ID != "grok-4.7" {
		t.Fatalf("unexpected cold-start models: %+v", models)
	}
}
