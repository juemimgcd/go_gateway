package gateway

import (
	"fmt"
	"go.yaml.in/yaml/v3"
	"slices"
	"strings"
	"time"
)

type BreakerPolicy struct {
	Failures        int           `yaml:"consecutive_failures"`
	Open            time.Duration `yaml:"open_for"`
	DefaultCooldown time.Duration `yaml:"rate_limit_default_cooldown"`
	MaxCooldown     time.Duration `yaml:"rate_limit_max_cooldown"`
}
type AppLimits struct {
	Handlers int `yaml:"max_active_handlers"`
	Inflight int `yaml:"max_inflight"`
	RPM      int `yaml:"requests_per_minute"`
}
type Application struct {
	ID     string    `yaml:"id"`
	Models []string  `yaml:"allowed_models"`
	Limits AppLimits `yaml:"limits"`
}
type GatewayKey struct {
	ID      string     `yaml:"id"`
	App     string     `yaml:"application_id"`
	Env     string     `yaml:"secret_env"`
	Enabled *bool      `yaml:"enabled"`
	Expires *time.Time `yaml:"expires_at"`
	Models  []string   `yaml:"allowed_models"`
	Scopes  []string   `yaml:"scopes"`
}
type routeKey struct{ Protocol, Alias string }
type Route struct {
	Alias      string        `yaml:"model"`
	Protocol   string        `yaml:"protocol"`
	Caps       []string      `yaml:"capabilities"`
	Candidates []Binding     `yaml:"candidates"`
	Total      time.Duration `yaml:"total_timeout"`
	State      string        `yaml:"state_policy"`
}
type Binding struct {
	MaxOutputTokens int64    `yaml:"max_output_tokens,omitempty"`
	Channel         string   `yaml:"channel"`
	Model           string   `yaml:"upstream_model"`
	Caps            []string `yaml:"capabilities"`
	Price           string   `yaml:"pricing_ref"`
	pricing         Pricing
}

func (c *Config) compileV2() error {
	if c.Models != nil || c.Limits.EventBytes != 0 || c.Limits.ResponseBytes != 0 {
		return fmt.Errorf("legacy models and size fields cannot be used in v2")
	}
	if !envName.MatchString(c.Database.URLEnv) || !envName.MatchString(c.Admin.ReadKeyEnv) || c.Database.URLEnv == c.Admin.ReadKeyEnv {
		return fmt.Errorf("invalid database/admin environment references")
	}
	l := &c.Limits
	l.EventBytes, l.ResponseBytes = l.SSEEventBytes, l.JSONBytes
	if l.CodexTerminalBytes < 0 || l.CodexTerminalBytes > 256<<20 || int64(l.CodexTerminalBytes) > l.SSEBytes {
		return fmt.Errorf("codex_terminal_event_bytes must fit within 256 MiB and sse_response_bytes")
	}
	if l.SSEBytes < int64(l.EventBytes) || l.SSEBytes > 1<<30 || l.ObserverBytes < 1 || l.ObserverBytes > l.EventBytes || int64(l.ObserverBytes) > l.JSONBytes {
		return fmt.Errorf("invalid observer or transport byte limits")
	}
	if c.Server.MaxHeaderBytes < 1 || c.Server.MaxHeaderBytes > 1<<20 || c.Timeouts.MaxTotal < c.Timeouts.Total || c.Timeouts.ReadHeaders <= 0 || c.Timeouts.RequestBody <= 0 {
		return fmt.Errorf("invalid header or timeout limits")
	}
	if c.Retry.MaxAttempts < 1 || c.Retry.MaxAttempts > 2 || c.Retry.Policy != "only_proven_not_sent" || c.Breaker.Failures < 1 || c.Breaker.Open <= 0 || c.Breaker.DefaultCooldown <= 0 || c.Breaker.MaxCooldown < c.Breaker.DefaultCooldown {
		return fmt.Errorf("invalid retry/breaker policy")
	}
	profiles := map[string]Pricing{}
	for _, p := range c.Profiles {
		if !identifier.MatchString(p.ID) || p.Version == "" || profiles[p.ID].ID != "" {
			return fmt.Errorf("invalid or duplicate pricing profile %q", p.ID)
		}
		if err := p.validateProfile(); err != nil {
			return fmt.Errorf("profile %s: %w", p.ID, err)
		}
		profiles[p.ID] = p
	}
	secretRefs := map[string]bool{c.Admin.ReadKeyEnv: true, c.Database.URLEnv: true}
	for _, k := range c.GatewayKeys {
		if secretRefs[k.Env] {
			return fmt.Errorf("duplicate secret reference on key %s", k.ID)
		}
		secretRefs[k.Env] = true
	}
	channels := map[string]Channel{}
	for i := range c.Channels {
		ch := &c.Channels[i]
		if ch.Protocol != "" || ch.APIKeyEnv != "" || ch.CredentialFile != "" {
			return fmt.Errorf("channel %s: use v2 credentials and protocols", ch.ID)
		}
		ch.Protocol = ch.Provider
		switch ch.Provider {
		case "openai_compatible", "anthropic":
			if ch.Credentials.Type != "api_key" || secretRefs[ch.Credentials.SecretEnv] || ch.Credentials.File != "" {
				return fmt.Errorf("channel %s: invalid upstream credential", ch.ID)
			}
			ch.APIKeyEnv = ch.Credentials.SecretEnv
		case "codex":
			if ch.Credentials.Type != "oauth" || ch.Credentials.SecretEnv != "" {
				return fmt.Errorf("invalid Codex credential")
			}
			ch.CredentialFile = ch.Credentials.File
		default:
			return fmt.Errorf("unimplemented provider %q", ch.Provider)
		}
		if len(ch.Protocols) == 0 {
			return fmt.Errorf("channel %s has no protocol", ch.ID)
		}
		for _, p := range ch.Protocols {
			if !(ch.Provider == "anthropic" && p == "anthropic_messages" || ch.Provider == "openai_compatible" && (p == "chat_completions" || p == "responses") || ch.Provider == "codex" && p == "responses") {
				return fmt.Errorf("protocol %s incompatible with channel %s", p, ch.ID)
			}
		}
		if ch.Provider == "anthropic" {
			if !slices.Equal(ch.Options.Versions, []string{"2023-06-01"}) || ch.Options.Default != "" && ch.Options.Default != "2023-06-01" || len(ch.Options.Betas) > 0 {
				return fmt.Errorf("Messages adapter supports 2023-06-01 without betas")
			}
		} else if len(ch.Options.Versions)+len(ch.Options.Betas) > 0 || ch.Options.Default != "" {
			return fmt.Errorf("unexpected version options on %s", ch.ID)
		}
		channels[ch.ID] = *ch
	}
	c.routeIndex = map[routeKey]Model{}
	aliases := map[string]bool{}
	for _, r := range c.Routes {
		k := routeKey{r.Protocol, r.Alias}
		if !identifier.MatchString(r.Alias) || c.routeIndex[k].Bindings != nil || len(r.Candidates) == 0 || r.Total < 0 || r.Total > c.Timeouts.MaxTotal || r.State != "" && (r.State != "client_history_only" || r.Protocol != "responses") {
			return fmt.Errorf("invalid or duplicate route %s/%s", k.Protocol, k.Alias)
		}
		m := Model{Bindings: map[string]Binding{}, Total: r.Total, Stream: slices.Contains(r.Caps, "streaming"), Tools: slices.Contains(r.Caps, "function_calling"), Reasoning: slices.Contains(r.Caps, "reasoning_passthrough"), StructuredOutput: slices.Contains(r.Caps, "structured_output")}
		if !slices.Contains(r.Caps, "text") || m.Reasoning && len(r.Candidates) != 1 {
			return fmt.Errorf("route %s: invalid core capabilities or reasoning credential domain", r.Alias)
		}
		enabled := false
		for _, b := range r.Candidates {
			ch := channels[b.Channel]
			p := profiles[b.Price]
			if b.MaxOutputTokens < 0 || !slices.Contains(ch.Protocols, r.Protocol) || !identifier.MatchString(b.Model) || p.ID == "" || m.Bindings[b.Channel].Channel != "" || ch.Provider == "codex" && len(r.Candidates) != 1 {
				return fmt.Errorf("route %s: invalid binding %s", r.Alias, b.Channel)
			}
			for _, cap := range b.Caps {
				switch cap {
				case "text", "streaming", "function_calling", "reasoning_passthrough":
				case "structured_output":
					if r.Protocol == "anthropic_messages" {
						return fmt.Errorf("structured Messages output unsupported")
					}
				default:
					return fmt.Errorf("unsupported capability %s", cap)
				}
			}
			for _, cap := range r.Caps {
				if !slices.Contains(b.Caps, cap) {
					return fmt.Errorf("channel %s lacks %s", ch.ID, cap)
				}
			}
			if ch.Provider == "codex" && p.Basis != "subscription" {
				return fmt.Errorf("Codex channel %s requires subscription pricing", ch.ID)
			}
			if p.Strategy == "anthropic_cache" && r.Protocol != "anthropic_messages" || p.Strategy == "openai_cache" && r.Protocol == "anthropic_messages" {
				return fmt.Errorf("incompatible cache price on %s", ch.ID)
			}
			b.pricing = p
			m.Channels = append(m.Channels, ch.ID)
			m.Bindings[ch.ID] = b
			enabled = enabled || ch.Enabled
		}
		if !enabled {
			return fmt.Errorf("route %s has no enabled candidate", r.Alias)
		}
		aliases[r.Alias] = true
		c.routeIndex[k] = m
	}
	apps, keys := map[string]bool{}, map[string]bool{}
	for _, a := range c.Applications {
		if !identifier.MatchString(a.ID) || a.ID == "legacy_unattributed" || apps[a.ID] || a.Models == nil || a.Limits.Handlers < 1 || a.Limits.Inflight < 1 || a.Limits.RPM < 1 || a.Limits.Handlers > 65536 || a.Limits.Inflight > 65536 {
			return fmt.Errorf("invalid application %q", a.ID)
		}
		for _, name := range a.Models {
			if !aliases[name] {
				return fmt.Errorf("application %s: unknown model %s", a.ID, name)
			}
		}
		apps[a.ID] = true
	}
	for _, k := range c.GatewayKeys {
		if !identifier.MatchString(k.ID) || apps[k.ID] || keys[k.ID] || !apps[k.App] || k.Enabled == nil || !envName.MatchString(k.Env) || k.Scopes == nil {
			return fmt.Errorf("invalid gateway key %s", k.ID)
		}
		for _, scope := range k.Scopes {
			if scope != "inference:invoke" && scope != "usage:read" {
				return fmt.Errorf("unknown scope %s", scope)
			}
		}
		for _, name := range k.Models {
			if !aliases[name] {
				return fmt.Errorf("key %s: unknown model %s", k.ID, name)
			}
		}
		keys[k.ID] = true
	}
	if len(aliases) == 0 || len(apps) == 0 || len(keys) == 0 {
		return fmt.Errorf("routes, applications and gateway_keys are required")
	}
	return nil
}

// YAML decodes bare numbers into Go strings. Price literals and versions
// must retain their declared string type, including a deliberate zero price.
func checkScalarTypes(data []byte) error {
	// Decode mappings normally so aliases, merges and explicit overrides follow
	// the same rules as Config. Preserve the YAML tag of each effective value.
	var fields struct {
		Profiles []map[string]yaml.Node `yaml:"pricing_profiles"`
		Keys     []map[string]yaml.Node `yaml:"gateway_keys"`
	}
	if err := yaml.Unmarshal(data, &fields); err != nil {
		return err
	}
	for _, profile := range fields.Profiles {
		for k, v := range profile {
			if (k == "version" || strings.HasSuffix(k, "_per_million")) && v.ShortTag() != "!!str" {
				return fmt.Errorf("profile field %s must be a quoted string", k)
			}
		}
	}
	for _, key := range fields.Keys {
		if v, ok := key["allowed_models"]; ok && v.ShortTag() != "!!seq" {
			return fmt.Errorf("key allowed_models must be an explicit list or omitted")
		}
		if v, ok := key["expires_at"]; ok && v.ShortTag() != "!!null" && v.ShortTag() != "!!str" {
			return fmt.Errorf("expires_at must be a quoted RFC3339 timestamp")
		}
	}
	return nil
}
