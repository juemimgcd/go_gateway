package gateway

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"net"
	"net/url"
	"os"
	"regexp"
	"time"

	"go.yaml.in/yaml/v3"
)

type Config struct {
	Server struct {
		Listen   string        `yaml:"listen"`
		Shutdown time.Duration `yaml:"shutdown"`
	} `yaml:"server"`
	Limits struct {
		RequestsPerMinute int   `yaml:"requests_per_minute"`
		MaxInflight       int   `yaml:"max_inflight"`
		RequestBytes      int64 `yaml:"request_bytes"`
		EventBytes        int   `yaml:"event_bytes"`
		ResponseBytes     int64 `yaml:"response_bytes"`
	} `yaml:"limits"`
	Timeouts struct {
		Connect time.Duration `yaml:"connect"`
		Headers time.Duration `yaml:"response_headers"`
		Idle    time.Duration `yaml:"stream_idle"`
		Write   time.Duration `yaml:"downstream_write"`
		Total   time.Duration `yaml:"total"`
		Persist time.Duration `yaml:"persist"`
	} `yaml:"timeouts"`
	Channels []Channel        `yaml:"channels"`
	Models   map[string]Model `yaml:"models"`
	Version  string           `yaml:"-"`
}

type Channel struct {
	ID             string `yaml:"id"`
	Protocol       string `yaml:"protocol"`
	BaseURL        string `yaml:"base_url"`
	APIKeyEnv      string `yaml:"api_key_env"`
	CredentialFile string `yaml:"credential_file"`
	Enabled        bool   `yaml:"enabled"`
	MaxInflight    int    `yaml:"max_inflight"`
}

type Model struct {
	Model            string   `yaml:"model"`
	Channels         []string `yaml:"channels"`
	Stream           bool     `yaml:"stream"`
	Tools            bool     `yaml:"tools"`
	StructuredOutput bool     `yaml:"structured_output"`
	Pricing          Pricing  `yaml:"pricing"`
}

type Pricing struct {
	Basis    string `yaml:"basis" json:"basis"`
	Currency string `yaml:"currency" json:"currency"`
	Input    string `yaml:"input_per_million" json:"input_per_million"`
	Output   string `yaml:"output_per_million" json:"output_per_million"`
	Cached   string `yaml:"cached_input_per_million" json:"cached_input_per_million"`
}

var identifier = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._/-]{0,127}$`)
var envName = regexp.MustCompile(`^[A-Z_][A-Z0-9_]*$`)

func LoadConfig(path string) (*Config, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read configuration: %w", err)
	}
	var c Config
	d := yaml.NewDecoder(bytes.NewReader(b))
	d.KnownFields(true)
	if err := d.Decode(&c); err != nil {
		return nil, fmt.Errorf("decode configuration: %w", err)
	}
	var extra any
	if err := d.Decode(&extra); err != io.EOF {
		return nil, fmt.Errorf("configuration must contain exactly one YAML document")
	}
	if _, _, err := net.SplitHostPort(c.Server.Listen); err != nil {
		return nil, fmt.Errorf("server.listen: %w", err)
	}
	if c.Server.Shutdown <= 0 || c.Limits.RequestsPerMinute < 1 || c.Limits.MaxInflight < 1 || c.Limits.RequestBytes < 1 || c.Limits.EventBytes < 1 || c.Limits.ResponseBytes < 1 {
		return nil, fmt.Errorf("shutdown, rate, concurrency and byte limits must be positive")
	}
	for name, duration := range map[string]time.Duration{"connect": c.Timeouts.Connect, "response_headers": c.Timeouts.Headers, "stream_idle": c.Timeouts.Idle, "downstream_write": c.Timeouts.Write, "total": c.Timeouts.Total, "persist": c.Timeouts.Persist} {
		if duration <= 0 {
			return nil, fmt.Errorf("timeouts.%s must be positive", name)
		}
	}
	channels := make(map[string]Channel)
	for _, ch := range c.Channels {
		if !identifier.MatchString(ch.ID) {
			return nil, fmt.Errorf("invalid channel ID %q", ch.ID)
		}
		if _, exists := channels[ch.ID]; exists {
			return nil, fmt.Errorf("duplicate channel %q", ch.ID)
		}
		u, err := url.Parse(ch.BaseURL)
		if err != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
			return nil, fmt.Errorf("channel %s: base_url must be an HTTP(S) URL without credentials, query or fragment", ch.ID)
		}
		if ch.MaxInflight < 1 {
			return nil, fmt.Errorf("channel %s: max_inflight must be positive", ch.ID)
		}
		switch ch.Protocol {
		case "codex":
			if ch.CredentialFile == "" || ch.APIKeyEnv != "" {
				return nil, fmt.Errorf("channel %s: codex requires credential_file and no api_key_env", ch.ID)
			}
		case "responses", "chat_completions":
			if !envName.MatchString(ch.APIKeyEnv) || ch.CredentialFile != "" {
				return nil, fmt.Errorf("channel %s: API protocol requires api_key_env and no credential_file", ch.ID)
			}
		default:
			return nil, fmt.Errorf("channel %s: unsupported protocol %q", ch.ID, ch.Protocol)
		}
		channels[ch.ID] = ch
	}
	if len(c.Models) == 0 {
		return nil, fmt.Errorf("at least one model is required")
	}
	for alias, model := range c.Models {
		if !identifier.MatchString(alias) || !identifier.MatchString(model.Model) || len(model.Channels) == 0 {
			return nil, fmt.Errorf("model %q: model name and channels are required", alias)
		}
		protocol := ""
		seen := make(map[string]bool)
		for _, id := range model.Channels {
			ch, exists := channels[id]
			if !exists || seen[id] {
				return nil, fmt.Errorf("model %s: missing or repeated channel %s", alias, id)
			}
			seen[id] = true
			// Codex has different request and billing semantics: never silently fail over to API billing.
			if protocol != "" && protocol != ch.Protocol {
				return nil, fmt.Errorf("model %s: candidate channels must use the same protocol", alias)
			}
			protocol = ch.Protocol
		}
		if protocol == "codex" && model.Pricing.Basis != "subscription" {
			return nil, fmt.Errorf("model %s: codex billing basis must be subscription", alias)
		}
		if err := model.Pricing.validate(); err != nil {
			return nil, fmt.Errorf("model %s: %w", alias, err)
		}
	}
	hash := sha256.Sum256(b)
	c.Version = hex.EncodeToString(hash[:])
	return &c, nil
}
