package gateway

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestConfigBoundary(t *testing.T) {
	b, err := os.ReadFile("testdata/legacy.yaml")
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		old, new string
		valid    bool
	}{
		{"https://chatgpt.com/backend-api", "https://chatgpt.com.example/backend-api", false}, {"https://chatgpt.com/backend-api", "http://chatgpt.com/backend-api", false}, {"https://chatgpt.com/backend-api", "https://chatgpt.com:444/backend-api", false}, {"enabled: true", "enabled: false", false}, {"max_active_handlers: 16", "max_active_handlers: 0", false}, {"max_active_handlers: 16", "unknown: 1", false}, {"max_active_handlers: 16", "", true},
	} {
		path := filepath.Join(t.TempDir(), "config.yaml")
		if err := os.WriteFile(path, []byte(strings.Replace(string(b), tc.old, tc.new, 1)), 0600); err != nil {
			t.Fatal(err)
		}
		c, err := LoadConfig(path)
		if (err == nil) != tc.valid || tc.valid && c.Limits.MaxActiveHandlers != 16 {
			t.Fatalf("%s -> %s: %v", tc.old, tc.new, err)
		}
	}
}
func TestAPIConfigAndLegacyPricing(t *testing.T) {
	b, err := os.ReadFile("testdata/legacy.yaml")
	if err != nil {
		t.Fatal(err)
	}
	legacy := strings.NewReplacer("protocol: codex", "protocol: responses", "https://chatgpt.com/backend-api", "https://api.example.com/v1", "credential_file: data/codex.json", "api_key_env: UPSTREAM_API_KEY", "basis: subscription", "basis: api\n      currency: CNY\n      input_per_million: '2'\n      output_per_million: '8'\n      cached_input_per_million: '0.2'").Replace(string(b))
	for _, tc := range []struct {
		old, new string
		valid    bool
	}{
		{"https://api.example.com/v1", "https://api.example.com/v1", true}, {"https://api.example.com/v1", "http://127.0.0.1/v1", false}, {"https://api.example.com/v1", "http://127.0.0.1/v1\n    allow_local_http: true", true}, {"https://api.example.com/v1", "http://api.example.com/v1\n    allow_local_http: true", false}, {"basis: api", "basis: api\n      input_pricing: flat", false}, {"UPSTREAM_API_KEY", "GATEWAY_READ_KEY", false},
	} {
		p := filepath.Join(t.TempDir(), "config.yaml")
		if err := os.WriteFile(p, []byte(strings.Replace(legacy, tc.old, tc.new, 1)), 0600); err != nil {
			t.Fatal(err)
		}
		cfg, err := LoadConfig(p)
		if (err == nil) != tc.valid || tc.valid && cfg.Models["codex"].Pricing.InputPricing != "cached" {
			t.Fatalf("%s: %v", tc.new, err)
		}
	}
}

func TestExplicitConfigMigration(t *testing.T) {
	old, err := LoadConfig("testdata/legacy.yaml")
	if err != nil {
		t.Fatal(err)
	}
	raw, err := old.ConvertLegacy("production", true)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "v2.yaml")
	if err := os.WriteFile(path, raw, 0600); err != nil {
		t.Fatal(err)
	}
	cfg, err := LoadConfig(path)
	if err != nil {
		t.Fatalf("converted config: %v\n%s", err, raw)
	}
	if len(cfg.Applications) != 1 || cfg.Applications[0].ID != "production" || len(cfg.GatewayKeys) != 2 || len(cfg.GatewayKeys[0].Scopes) != 1 || cfg.GatewayKeys[0].Scopes[0] != "inference:invoke" || cfg.Admin.ReadKeyEnv != "GATEWAY_READ_KEY" || cfg.Routes[0].Candidates[0].Price != cfg.Profiles[0].ID || cfg.Profiles[0].Basis != "subscription" {
		t.Fatalf("migration widened or lost access: %s", raw)
	}
}
