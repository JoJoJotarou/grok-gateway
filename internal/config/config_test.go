package config_test

import (
	"grok-gateway/internal/config"
	"testing"
)

func TestLoadFromLookup_DefaultsAndRequiredValidation(t *testing.T) {
	t.Parallel()

	t.Run("missing ADMIN_PASSWORD fails validation", func(t *testing.T) {
		t.Parallel()
		_, err := config.LoadFromLookup(mapLookup(map[string]string{}))
		if err == nil {
			t.Fatal("expected error when ADMIN_PASSWORD is missing, got nil")
		}
	})

	t.Run("minimal valid config applies sane defaults", func(t *testing.T) {
		t.Parallel()
		cfg, err := config.LoadFromLookup(mapLookup(map[string]string{
			"ADMIN_PASSWORD": "super-secret-password",
		}))
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if cfg.ListenAddr != "127.0.0.1:8090" {
			t.Fatalf("ListenAddr = %q, want 127.0.0.1:8090", cfg.ListenAddr)
		}
		if cfg.DBPath != "./data/gateway.db" {
			t.Fatalf("DBPath = %q, want ./data/gateway.db", cfg.DBPath)
		}
		if cfg.CLIProxyBaseURL != "http://127.0.0.1:8318" {
			t.Fatalf("CLIProxyBaseURL = %q, want http://127.0.0.1:8318", cfg.CLIProxyBaseURL)
		}
		if cfg.DisplayTimezone != "Asia/Shanghai" || cfg.Location == nil {
			t.Fatalf("DisplayTimezone = %q, Location = %v", cfg.DisplayTimezone, cfg.Location)
		}
		if cfg.LogRetentionDays != 30 {
			t.Fatalf("LogRetentionDays = %d, want 30", cfg.LogRetentionDays)
		}
		if cfg.XAIQuotaURL != "https://cli-chat-proxy.grok.com/v1/billing?format=credits" {
			t.Fatalf("XAIQuotaURL = %q", cfg.XAIQuotaURL)
		}
		if cfg.XAICatalogURL != "https://cli-chat-proxy.grok.com/v1/models" {
			t.Fatalf("XAICatalogURL = %q", cfg.XAICatalogURL)
		}
		if cfg.XAIClientVersion != "1.0.13" {
			t.Fatalf("XAIClientVersion = %q", cfg.XAIClientVersion)
		}
		if cfg.MaxInferenceBodyBytes != 16<<20 {
			t.Fatalf("MaxInferenceBodyBytes = %d, want %d", cfg.MaxInferenceBodyBytes, 16<<20)
		}
	})

	t.Run("custom values trim slashes and validate urls and integers", func(t *testing.T) {
		t.Parallel()
		cfg, err := config.LoadFromLookup(mapLookup(map[string]string{
			"ADMIN_PASSWORD":           "pw",
			"PUBLIC_BASE_URL":          "https://grok.example.com/",
			"CLIPROXY_BASE_URL":        "https://cliproxy.example.com:2053/",
			"CLIPROXY_API_KEY":         "sk-internal",
			"CLIPROXY_MGMT_SECRET":     "mgmt-secret",
			"DISPLAY_TIMEZONE":         "UTC",
			"LOG_RETENTION_DAYS":       "14",
			"MAX_INFERENCE_BODY_BYTES": "4194304",
		}))
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if cfg.PublicBaseURL != "https://grok.example.com" {
			t.Fatalf("PublicBaseURL = %q", cfg.PublicBaseURL)
		}
		if cfg.CLIProxyBaseURL != "https://cliproxy.example.com:2053" {
			t.Fatalf("CLIProxyBaseURL = %q", cfg.CLIProxyBaseURL)
		}
		if cfg.LogRetentionDays != 14 {
			t.Fatalf("LogRetentionDays = %d", cfg.LogRetentionDays)
		}
		if cfg.MaxInferenceBodyBytes != 4194304 {
			t.Fatalf("MaxInferenceBodyBytes = %d", cfg.MaxInferenceBodyBytes)
		}
	})

	t.Run("invalid URL, timezone, or numeric values fail", func(t *testing.T) {
		t.Parallel()
		cases := []map[string]string{
			{"ADMIN_PASSWORD": "pw", "CLIPROXY_BASE_URL": "ftp://invalid"},
			{"ADMIN_PASSWORD": "pw", "PUBLIC_BASE_URL": "not-a-url"},
			{"ADMIN_PASSWORD": "pw", "DISPLAY_TIMEZONE": "Mars/Olympus"},
			{"ADMIN_PASSWORD": "pw", "LOG_RETENTION_DAYS": "0"},
			{"ADMIN_PASSWORD": "pw", "MAX_INFERENCE_BODY_BYTES": "-5"},
		}
		for _, tc := range cases {
			if _, err := config.LoadFromLookup(mapLookup(tc)); err == nil {
				t.Fatalf("expected error for %v, got nil", tc)
			}
		}
	})
}

func mapLookup(m map[string]string) func(string) (string, bool) {
	return func(k string) (string, bool) {
		v, ok := m[k]
		return v, ok
	}
}
