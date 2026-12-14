package syncer

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"grok-gateway/internal/quota"
	"io"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"
)

const maxCatalogResponseBytes = 4 << 20

// ModelItem represents a curated model shown in the friend dashboard and returned by GET /v1/models.
type ModelItem struct {
	ID          string `json:"id"`
	DisplayName string `json:"display_name"`
	Description string `json:"description"`
	Created     int64  `json:"-"`
	OwnedBy     string `json:"-"`
}

// CatalogStatus reports catalog synchronization health for /api/admin/status.
type CatalogStatus struct {
	Source     string      `json:"source"` // "official" | "fallback" | "empty"
	LastSynced int64       `json:"last_synced"`
	LastError  string      `json:"last_error,omitempty"`
	Models     []ModelItem `json:"models"`
}

// Options configures Catalog synchronization.
type Options struct {
	CLIProxyBaseURL string
	CLIProxyAPIKey  string
	XAICatalogURL   string
	Upstream        *quota.UpstreamClient
	HTTPClient      *http.Client
}

// Catalog caches the curated Grok Build model catalog with primary official sync,
// cache preservation on refresh error, and cold-start fallback to CLIProxyAPI /v1/models.
type Catalog struct {
	cliProxyBaseURL string
	cliProxyAPIKey  string
	xaiCatalogURL   string
	upstream        *quota.UpstreamClient
	httpClient      *http.Client

	mu            sync.RWMutex
	models        []ModelItem
	openAIPayload []byte
	source        string
	lastSynced    int64
	lastError     string
}

// NewCatalog initializes an empty Catalog ready for Sync.
func NewCatalog(opts Options) *Catalog {
	hc := opts.HTTPClient
	if hc == nil {
		hc = &http.Client{Timeout: 10 * time.Second}
	}
	c := &Catalog{
		cliProxyBaseURL: strings.TrimRight(opts.CLIProxyBaseURL, "/"),
		cliProxyAPIKey:  opts.CLIProxyAPIKey,
		xaiCatalogURL:   opts.XAICatalogURL,
		upstream:        opts.Upstream,
		httpClient:      hc,
		source:          "empty",
	}
	c.openAIPayload = encodeOpenAIModelList(nil)
	return c
}

// Sync refreshes the display catalog. On refresh error, any existing cached catalog is preserved.
// Only on cold start (empty cache) when management is unavailable/failing does it fall back
// directly to GET <CLIProxyBaseURL>/v1/models without maintaining hardcoded blacklists.
func (c *Catalog) Sync(ctx context.Context) error {
	if c.upstream != nil && c.upstream.MgmtConfigured() {
		items, err := c.fetchOfficialModels(ctx)
		if err == nil && len(items) > 0 {
			c.store(items, "official")
			return nil
		}

		// Preserve existing cache on refresh failure; only fall back on cold start.
		if c.hasCachedModels() {
			c.recordError(err)
			return err
		}

		fallbackItems, fbErr := c.fetchFallbackModels(ctx)
		if fbErr == nil && len(fallbackItems) > 0 {
			c.store(fallbackItems, "fallback")
			c.recordError(err)
			return nil
		}
		if err != nil {
			c.recordError(err)
			return err
		}
		c.recordError(fbErr)
		return fbErr
	}

	// Management secret not configured -> direct CLIProxyAPI /v1/models.
	items, err := c.fetchFallbackModels(ctx)
	if err != nil {
		c.recordError(err)
		return err
	}
	c.store(items, "fallback")
	return nil
}

// Models returns a copy of the currently cached display models.
func (c *Catalog) Models() []ModelItem {
	c.mu.RLock()
	defer c.mu.RUnlock()
	out := make([]ModelItem, len(c.models))
	copy(out, c.models)
	return out
}

// OpenAIListPayload returns the pre-encoded OpenAI-compatible GET /v1/models JSON payload.
func (c *Catalog) OpenAIListPayload() []byte {
	c.mu.RLock()
	defer c.mu.RUnlock()
	out := make([]byte, len(c.openAIPayload))
	copy(out, c.openAIPayload)
	return out
}

// Status returns catalog sync status and current display models for /api/admin/status.
func (c *Catalog) Status() CatalogStatus {
	c.mu.RLock()
	defer c.mu.RUnlock()
	models := make([]ModelItem, len(c.models))
	copy(models, c.models)
	return CatalogStatus{
		Source:     c.source,
		LastSynced: c.lastSynced,
		LastError:  c.lastError,
		Models:     models,
	}
}

// FetchAllUpstreamModels fetches the raw unfiltered model list from CLIProxyAPI for GET /v1/models?all=1.
func (c *Catalog) FetchAllUpstreamModels(ctx context.Context) ([]byte, int, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.cliProxyBaseURL+"/v1/models", nil)
	if err != nil {
		return nil, 0, fmt.Errorf("build upstream models request: %w", err)
	}
	if c.cliProxyAPIKey != "" {
		req.Header.Set("Authorization", "Bearer "+c.cliProxyAPIKey)
	}
	req.Header.Set("Accept", "application/json")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, 0, fmt.Errorf("fetch upstream models: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxCatalogResponseBytes))
	if err != nil {
		return nil, resp.StatusCode, fmt.Errorf("read upstream models body: %w", err)
	}
	return body, resp.StatusCode, nil
}

func (c *Catalog) fetchOfficialModels(ctx context.Context) ([]ModelItem, error) {
	auth, err := c.upstream.FindXAIAuth(ctx)
	if err != nil {
		return nil, err
	}
	statusCode, body, err := c.upstream.APICall(ctx, auth.AuthIndex, http.MethodGet, c.xaiCatalogURL, c.upstream.DefaultXAIHeaders())
	if err != nil {
		return nil, err
	}
	if statusCode != http.StatusOK {
		return nil, fmt.Errorf("official catalog endpoint returned HTTP %d", statusCode)
	}
	return parseModelList(body)
}

func (c *Catalog) fetchFallbackModels(ctx context.Context) ([]ModelItem, error) {
	body, statusCode, err := c.FetchAllUpstreamModels(ctx)
	if err != nil {
		return nil, err
	}
	if statusCode != http.StatusOK {
		return nil, fmt.Errorf("fallback /v1/models returned HTTP %d", statusCode)
	}
	return parseModelList(body)
}

func (c *Catalog) hasCachedModels() bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return len(c.models) > 0
}

func (c *Catalog) store(items []ModelItem, source string) {
	payload := encodeOpenAIModelList(items)
	c.mu.Lock()
	c.models = items
	c.openAIPayload = payload
	c.source = source
	c.lastSynced = time.Now().Unix()
	c.lastError = ""
	c.mu.Unlock()
}

func (c *Catalog) recordError(err error) {
	if err == nil {
		return
	}
	c.mu.Lock()
	c.lastError = err.Error()
	c.mu.Unlock()
}

func parseModelList(body []byte) ([]ModelItem, error) {
	var payload struct {
		Data []struct {
			ID          string `json:"id"`
			DisplayName string `json:"display_name"`
			Name        string `json:"name"`
			Description string `json:"description"`
			Created     int64  `json:"created"`
			OwnedBy     string `json:"owned_by"`
		} `json:"data"`
	}
	if err := json.Unmarshal(body, &payload); err != nil {
		return nil, fmt.Errorf("parse model list json: %w", err)
	}
	if len(payload.Data) == 0 {
		return nil, errors.New("empty model list returned by upstream")
	}

	seen := make(map[string]struct{}, len(payload.Data))
	items := make([]ModelItem, 0, len(payload.Data))
	for _, m := range payload.Data {
		id := strings.TrimSpace(m.ID)
		if id == "" {
			continue
		}
		if _, dup := seen[id]; dup {
			continue
		}
		seen[id] = struct{}{}

		displayName := strings.TrimSpace(m.DisplayName)
		if displayName == "" {
			displayName = strings.TrimSpace(m.Name)
		}
		if displayName == "" {
			displayName = deriveDisplayName(id)
		}

		description := strings.TrimSpace(m.Description)
		if description == "" {
			description = deriveDescription(id)
		}

		ownedBy := strings.TrimSpace(m.OwnedBy)
		if ownedBy == "" {
			ownedBy = "xai"
		}

		items = append(items, ModelItem{
			ID:          id,
			DisplayName: displayName,
			Description: description,
			Created:     m.Created,
			OwnedBy:     ownedBy,
		})
	}

	sortModels(items)
	return items, nil
}

func sortModels(items []ModelItem) {
	sort.Slice(items, func(i, j int) bool {
		if items[i].Created != items[j].Created {
			return items[i].Created > items[j].Created
		}
		// Tie-breaker: base model before its -fast variant, otherwise higher version/ID first.
		li, lj := strings.ToLower(items[i].ID), strings.ToLower(items[j].ID)
		iFast, jFast := strings.HasSuffix(li, "-fast"), strings.HasSuffix(lj, "-fast")
		if iFast != jFast {
			return !iFast
		}
		return li > lj
	})
}

func deriveDisplayName(id string) string {
	lower := strings.ToLower(id)
	parts := strings.Split(lower, "-")
	var out []string
	for _, p := range parts {
		switch p {
		case "":
			continue
		case "build":
			// "grok-4.7-build-fast" -> "Grok 4.7 Fast"
			continue
		case "grok":
			out = append(out, "Grok")
		case "fast":
			out = append(out, "Fast")
		case "mini":
			out = append(out, "Mini")
		default:
			out = append(out, p)
		}
	}
	if len(out) == 0 {
		return id
	}
	return strings.Join(out, " ")
}

func deriveDescription(id string) string {
	lower := strings.ToLower(id)
	if strings.HasSuffix(lower, "-fast") {
		return "Fast variant · 2x 消耗"
	}
	return ""
}

func encodeOpenAIModelList(items []ModelItem) []byte {
	type openAIModel struct {
		ID      string `json:"id"`
		Object  string `json:"object"`
		Created int64  `json:"created"`
		OwnedBy string `json:"owned_by"`
	}
	data := make([]openAIModel, 0, len(items))
	for _, it := range items {
		owned := it.OwnedBy
		if owned == "" {
			owned = "xai"
		}
		data = append(data, openAIModel{
			ID:      it.ID,
			Object:  "model",
			Created: it.Created,
			OwnedBy: owned,
		})
	}
	b, _ := json.Marshal(map[string]any{
		"object": "list",
		"data":   data,
	})
	return b
}
