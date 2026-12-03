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
	"path"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"

	"go.yaml.in/yaml/v3"
)

type Config struct {
	SchemaVersion int `yaml:"config_schema_version"`
	Database      struct {
		URLEnv string `yaml:"url_env"`
	} `yaml:"database"`
	Admin struct {
		ReadKeyEnv string `yaml:"read_key_env"`
	} `yaml:"admin"`
	Applications []Application `yaml:"applications"`
	GatewayKeys  []GatewayKey  `yaml:"gateway_keys"`
	Routes       []Route       `yaml:"routes"`
	Profiles     []Pricing     `yaml:"pricing_profiles"`
	Retry        struct {
		MaxAttempts int    `yaml:"max_attempts"`
		Policy      string `yaml:"policy"`
	} `yaml:"retry"`
	Breaker    BreakerPolicy `yaml:"breaker"`
	routeIndex map[routeKey]Model
	Server     struct {
		MaxHeaderBytes int           `yaml:"max_header_bytes"`
		Listen         string        `yaml:"listen"`
		Shutdown       time.Duration `yaml:"shutdown"`
	} `yaml:"server"`
	Limits struct {
		MaxActiveHandlers  int   `yaml:"max_active_handlers"`
		RequestsPerMinute  int   `yaml:"requests_per_minute"`
		MaxInflight        int   `yaml:"max_inflight"`
		RequestBytes       int64 `yaml:"request_bytes"`
		JSONBytes          int64 `yaml:"json_response_bytes"`
		SSEEventBytes      int   `yaml:"sse_event_bytes"`
		CodexTerminalBytes int   `yaml:"codex_terminal_event_bytes,omitempty"`
		SSEBytes           int64 `yaml:"sse_response_bytes"`
		ObserverBytes      int   `yaml:"observer_bytes"`
		EventBytes         int   `yaml:"event_bytes,omitempty"`
		ResponseBytes      int64 `yaml:"response_bytes,omitempty"`
	} `yaml:"limits"`
	Timeouts struct {
		ReadHeaders time.Duration `yaml:"read_headers"`
		RequestBody time.Duration `yaml:"request_body"`
		MaxTotal    time.Duration `yaml:"max_total"`
		Connect     time.Duration `yaml:"connect"`
		Headers     time.Duration `yaml:"response_headers"`
		Idle        time.Duration `yaml:"stream_idle"`
		Write       time.Duration `yaml:"downstream_write"`
		Total       time.Duration `yaml:"total"`
		Persist     time.Duration `yaml:"persist"`
	} `yaml:"timeouts"`
	Channels []Channel        `yaml:"channels"`
	Models   map[string]Model `yaml:"models,omitempty"`
	Version  string           `yaml:"-"`
}

type Channel struct {
	Provider    string   `yaml:"provider"`
	Protocols   []string `yaml:"protocols"`
	Credentials struct {
		Type      string `yaml:"type"`
		SecretEnv string `yaml:"secret_env,omitempty"`
		File      string `yaml:"file,omitempty"`
	} `yaml:"credentials"`
	Options struct {
		Versions []string `yaml:"allowed_versions"`
		Default  string   `yaml:"default_version"`
		Betas    []string `yaml:"allowed_betas"`
	} `yaml:"protocol_options,omitempty"`
	ID             string `yaml:"id"`
	Protocol       string `yaml:"protocol,omitempty"`
	BaseURL        string `yaml:"base_url"`
	AllowLocalHTTP bool   `yaml:"allow_local_http,omitempty"`
	APIKeyEnv      string `yaml:"api_key_env,omitempty"`
	CredentialFile string `yaml:"credential_file,omitempty"`
	Enabled        bool   `yaml:"enabled"`
	MaxInflight    int    `yaml:"max_inflight"`
}

type Model struct {
	Bindings         map[string]Binding `yaml:"-"`
	Reasoning        bool               `yaml:"-"`
	Total            time.Duration      `yaml:"-"`
	Model            string             `yaml:"model"`
	Channels         []string           `yaml:"channels"`
	Stream           bool               `yaml:"stream"`
	Tools            bool               `yaml:"tools"`
	StructuredOutput bool               `yaml:"structured_output"`
	Pricing          Pricing            `yaml:"pricing"`
}

func (m Model) totalTimeout(defaultTotal time.Duration) time.Duration {
	if m.Total > 0 {
		return m.Total
	}
	return defaultTotal
}

type Pricing struct {
	ID       string `yaml:"id" json:"id,omitempty"`
	Version  string `yaml:"version" json:"version,omitempty"`
	Strategy string `yaml:"strategy,omitempty" json:"strategy,omitempty"`
	Read     string `yaml:"cache_read_per_million,omitempty" json:"cache_read_per_million,omitempty"`
	Write5   string `yaml:"cache_write_5m_per_million,omitempty" json:"cache_write_5m_per_million,omitempty"`
	Write1   string `yaml:"cache_write_1h_per_million,omitempty" json:"cache_write_1h_per_million,omitempty"`
	Applies  struct {
		Tiers  []string `yaml:"service_tiers" json:"service_tiers,omitempty"`
		Max    *int64   `yaml:"input_tokens_max" json:"input_tokens_max,omitempty"`
		Models []string `yaml:"reported_models" json:"reported_models,omitempty"`
	} `yaml:"applies_to,omitempty" json:"applies_to"`
	InputPricing string `yaml:"input_pricing,omitempty" json:"input_pricing,omitempty"`
	Basis        string `yaml:"basis" json:"basis"`
	Currency     string `yaml:"currency,omitempty" json:"currency"`
	Input        string `yaml:"input_per_million,omitempty" json:"input_per_million"`
	Output       string `yaml:"output_per_million,omitempty" json:"output_per_million"`
	Cached       string `yaml:"cached_input_per_million,omitempty" json:"cached_input_per_million"`
}

var identifier = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._/-]{0,127}$`)
var envName = regexp.MustCompile(`^[A-Z_][A-Z0-9_]*$`)

func LoadConfig(configPath string) (*Config, error) {
	b, err := os.ReadFile(configPath)
	if err != nil {
		return nil, fmt.Errorf("read configuration: %w", err)
	}
	return parseConfig(b)
}

func parseConfig(b []byte) (*Config, error) {
	var c Config
	c.Limits.MaxActiveHandlers = 16
	d := yaml.NewDecoder(bytes.NewReader(b))
	d.KnownFields(true)
	if err := d.Decode(&c); err != nil {
		return nil, fmt.Errorf("decode configuration: %w", err)
	}
	var extra any
	if err := d.Decode(&extra); err != io.EOF {
		return nil, fmt.Errorf("configuration must contain exactly one YAML document")
	}
	if c.SchemaVersion == 2 {
		if err := checkScalarTypes(b); err != nil {
			return nil, err
		}
		if err := c.compileV2(); err != nil {
			return nil, err
		}
	} else if c.SchemaVersion != 0 || len(c.GatewayKeys)+len(c.Applications)+len(c.Routes) > 0 {
		return nil, fmt.Errorf("expected config_schema_version: 2")
	}
	_, port, err := net.SplitHostPort(c.Server.Listen)
	if err == nil {
		_, err = net.LookupPort("tcp", port)
	}
	if err != nil {
		return nil, fmt.Errorf("server.listen: %w", err)
	}
	if c.Server.Shutdown <= 0 || c.Limits.RequestsPerMinute < 1 {
		return nil, fmt.Errorf("shutdown and requests_per_minute must be positive")
	}
	for _, limit := range []struct {
		name       string
		value, max int64
	}{
		{"max_active_handlers", int64(c.Limits.MaxActiveHandlers), 65536}, {"max_inflight", int64(c.Limits.MaxInflight), 65536},
		{"request_bytes", c.Limits.RequestBytes, 64 << 20}, {"event_bytes", int64(c.Limits.EventBytes), 64 << 20}, {"response_bytes", c.Limits.ResponseBytes, 256 << 20},
	} {
		if limit.value < 1 || limit.value > limit.max {
			return nil, fmt.Errorf("limits.%s must be between 1 and %d", limit.name, limit.max)
		}
	}
	for name, duration := range map[string]time.Duration{"connect": c.Timeouts.Connect, "response_headers": c.Timeouts.Headers, "stream_idle": c.Timeouts.Idle, "downstream_write": c.Timeouts.Write, "total": c.Timeouts.Total, "persist": c.Timeouts.Persist} {
		if duration <= 0 {
			return nil, fmt.Errorf("timeouts.%s must be positive", name)
		}
	}
	if c.Timeouts.Connect > c.Timeouts.Total || c.Timeouts.Headers > c.Timeouts.Total || c.Timeouts.Idle > c.Timeouts.Total || c.Timeouts.Write > c.Timeouts.Total {
		return nil, fmt.Errorf("per-operation timeouts must fit inside total")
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
		if u.Hostname() == "" || u.ForceQuery || strings.ContainsAny(ch.BaseURL, "?#") || strings.Contains(u.EscapedPath(), "%") || path.Clean("/"+strings.Trim(u.Path, "/")) != "/"+strings.Trim(u.Path, "/") {
			return nil, fmt.Errorf("channel %s: invalid URL path or host", ch.ID)
		}
		if port := u.Port(); port != "" {
			n, err := strconv.Atoi(port)
			if err != nil || n < 1 || n > 65535 {
				return nil, fmt.Errorf("channel %s: invalid port", ch.ID)
			}
		}
		if ch.MaxInflight > 65536 || ch.MaxInflight < 1 {
			return nil, fmt.Errorf("channel %s: max_inflight must be positive", ch.ID)
		}
		switch ch.Protocol {
		case "codex":
			if strings.TrimSuffix(ch.BaseURL, "/") != "https://chatgpt.com/backend-api" || ch.AllowLocalHTTP {
				return nil, fmt.Errorf("channel %s: unexpected Codex credential destination", ch.ID)
			}
			path := filepath.Clean(ch.CredentialFile)
			if filepath.Ext(path) != ".json" || (!filepath.IsAbs(path) && !strings.HasPrefix(path, "data"+string(filepath.Separator))) {
				return nil, fmt.Errorf("channel %s: use a JSON credential file in data/ or an absolute path in a private secrets directory", ch.ID)
			}
			if ch.APIKeyEnv != "" {
				return nil, fmt.Errorf("channel %s: codex requires credential_file and no api_key_env", ch.ID)
			}
		case "responses", "chat_completions", "openai_compatible", "anthropic":
			host := u.Hostname()
			if u.ForceQuery || (u.Scheme == "http" && !(ch.AllowLocalHTTP && (host == "localhost" || net.ParseIP(host).IsLoopback()))) {
				return nil, fmt.Errorf("channel %s: HTTPS required except explicitly enabled loopback HTTP", ch.ID)
			}
			switch ch.APIKeyEnv {
			case "GATEWAY_API_KEY", "GATEWAY_PREVIOUS_API_KEY", "GATEWAY_READ_KEY", "DATABASE_URL":
				return nil, fmt.Errorf("channel %s: api_key_env must name an upstream credential", ch.ID)
			}
			if !envName.MatchString(ch.APIKeyEnv) || ch.CredentialFile != "" {
				return nil, fmt.Errorf("channel %s: API protocol requires api_key_env and no credential_file", ch.ID)
			}
		default:
			return nil, fmt.Errorf("channel %s: unsupported protocol %q", ch.ID, ch.Protocol)
		}
		channels[ch.ID] = ch
	}
	if c.SchemaVersion != 2 && len(c.Models) == 0 {
		return nil, fmt.Errorf("at least one model is required")
	}
	for alias, model := range c.Models {
		if !identifier.MatchString(alias) || !identifier.MatchString(model.Model) || len(model.Channels) == 0 {
			return nil, fmt.Errorf("model %q: model name and channels are required", alias)
		}
		enabled := false
		protocol := ""
		seen := make(map[string]bool)
		for _, id := range model.Channels {
			ch, exists := channels[id]
			if !exists || seen[id] {
				return nil, fmt.Errorf("model %s: missing or repeated channel %s", alias, id)
			}
			seen[id] = true
			enabled = enabled || ch.Enabled
			// Codex has different request and billing semantics: never silently fail over to API billing.
			if protocol != "" && protocol != ch.Protocol {
				return nil, fmt.Errorf("model %s: candidate channels must use the same protocol", alias)
			}
			protocol = ch.Protocol
		}
		if !enabled {
			return nil, fmt.Errorf("model %s: no enabled candidate", alias)
		}
		if protocol != "codex" && model.Pricing.Basis != "api" {
			return nil, fmt.Errorf("model %s: API protocol requires API pricing", alias)
		}
		if model.Pricing.Basis == "api" && model.Pricing.InputPricing == "" {
			model.Pricing.InputPricing = "cached"
			c.Models[alias] = model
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
