package config

import (
	"errors"
	"fmt"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
)

const (
	defaultListenAddr            = "127.0.0.1:8090"
	defaultDBPath                = "./data/gateway.db"
	defaultCLIProxyBaseURL       = "http://127.0.0.1:8318"
	defaultDisplayTimezone       = "Asia/Shanghai"
	defaultLogRetentionDays      = 30
	defaultXAIQuotaURL           = "https://cli-chat-proxy.grok.com/v1/billing?format=credits"
	defaultXAICatalogURL         = "https://cli-chat-proxy.grok.com/v1/models"
	defaultXAIClientVersion      = "1.0.13"
	defaultMaxInferenceBodyBytes = 16 << 20 // 16 MiB
)

// Config holds runtime configuration loaded from environment variables.
type Config struct {
	ListenAddr            string
	PublicBaseURL         string
	DBPath                string
	AdminPassword         string
	CLIProxyBaseURL       string
	CLIProxyAPIKey        string
	CLIProxyMgmtSecret    string
	DisplayTimezone       string
	Location              *time.Location
	LogRetentionDays      int
	XAIQuotaURL           string
	XAICatalogURL         string
	XAIClientVersion      string
	MaxInferenceBodyBytes int64
}

// Load reads configuration from the process environment.
func Load() (*Config, error) {
	return LoadFromLookup(os.LookupEnv)
}

// LoadFromLookup reads and validates configuration from the supplied lookup function.
func LoadFromLookup(lookup func(string) (string, bool)) (*Config, error) {
	get := func(key, fallback string) string {
		if v, ok := lookup(key); ok {
			trimmed := strings.TrimSpace(v)
			if trimmed != "" {
				return trimmed
			}
		}
		return fallback
	}

	adminPassword := get("ADMIN_PASSWORD", "")
	if adminPassword == "" {
		return nil, errors.New("ADMIN_PASSWORD is required")
	}

	publicBaseURL := strings.TrimRight(get("PUBLIC_BASE_URL", ""), "/")
	if publicBaseURL != "" {
		if err := validateHTTPURL("PUBLIC_BASE_URL", publicBaseURL); err != nil {
			return nil, err
		}
	}

	cliProxyBaseURL := strings.TrimRight(get("CLIPROXY_BASE_URL", defaultCLIProxyBaseURL), "/")
	if err := validateHTTPURL("CLIPROXY_BASE_URL", cliProxyBaseURL); err != nil {
		return nil, err
	}

	xaiQuotaURL := get("XAI_QUOTA_URL", defaultXAIQuotaURL)
	if err := validateHTTPURL("XAI_QUOTA_URL", xaiQuotaURL); err != nil {
		return nil, err
	}

	xaiCatalogURL := get("XAI_CATALOG_URL", defaultXAICatalogURL)
	if err := validateHTTPURL("XAI_CATALOG_URL", xaiCatalogURL); err != nil {
		return nil, err
	}

	displayTZ := get("DISPLAY_TIMEZONE", defaultDisplayTimezone)
	loc, err := time.LoadLocation(displayTZ)
	if err != nil {
		return nil, fmt.Errorf("invalid DISPLAY_TIMEZONE %q: %w", displayTZ, err)
	}

	retentionDays, err := parsePositiveInt("LOG_RETENTION_DAYS", get("LOG_RETENTION_DAYS", ""), defaultLogRetentionDays)
	if err != nil {
		return nil, err
	}

	maxBodyBytes, err := parsePositiveInt64("MAX_INFERENCE_BODY_BYTES", get("MAX_INFERENCE_BODY_BYTES", ""), defaultMaxInferenceBodyBytes)
	if err != nil {
		return nil, err
	}

	return &Config{
		ListenAddr:            get("LISTEN_ADDR", defaultListenAddr),
		PublicBaseURL:         publicBaseURL,
		DBPath:                get("DB_PATH", defaultDBPath),
		AdminPassword:         adminPassword,
		CLIProxyBaseURL:       cliProxyBaseURL,
		CLIProxyAPIKey:        get("CLIPROXY_API_KEY", ""),
		CLIProxyMgmtSecret:    get("CLIPROXY_MGMT_SECRET", ""),
		DisplayTimezone:       displayTZ,
		Location:              loc,
		LogRetentionDays:      retentionDays,
		XAIQuotaURL:           xaiQuotaURL,
		XAICatalogURL:         xaiCatalogURL,
		XAIClientVersion:      get("XAI_CLIENT_VERSION", defaultXAIClientVersion),
		MaxInferenceBodyBytes: maxBodyBytes,
	}, nil
}

func validateHTTPURL(name, raw string) error {
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return fmt.Errorf("invalid %s %q: must be a valid http(s) URL", name, raw)
	}
	return nil
}

func parsePositiveInt(name, raw string, fallback int) (int, error) {
	if raw == "" {
		return fallback, nil
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n <= 0 {
		return 0, fmt.Errorf("invalid %s %q: must be a positive integer", name, raw)
	}
	return n, nil
}

func parsePositiveInt64(name, raw string, fallback int64) (int64, error) {
	if raw == "" {
		return fallback, nil
	}
	n, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || n <= 0 {
		return 0, fmt.Errorf("invalid %s %q: must be a positive integer", name, raw)
	}
	return n, nil
}
