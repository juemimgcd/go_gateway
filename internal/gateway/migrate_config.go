package gateway

import (
	"fmt"
	"maps"
	"slices"
	"time"

	"go.yaml.in/yaml/v3"
)

// ConvertLegacy renders a single explicitly named application. It does not read
// credentials, write files, or attribute any historical database rows.
func (old Config) ConvertLegacy(application string, previous bool) ([]byte, error) {
	if old.SchemaVersion != 0 || !identifier.MatchString(application) || application == "legacy_unattributed" {
		return nil, fmt.Errorf("supply a legacy config and an explicit application ID")
	}
	c := old
	c.SchemaVersion = 2
	c.Models = nil
	c.Server.MaxHeaderBytes = 65536
	c.Timeouts.ReadHeaders = 5 * time.Second
	c.Timeouts.RequestBody = 15 * time.Second
	c.Timeouts.MaxTotal = max(600*time.Second, c.Timeouts.Total)
	c.Limits.JSONBytes = c.Limits.ResponseBytes
	c.Limits.SSEEventBytes = c.Limits.EventBytes
	c.Limits.SSEBytes = max(64<<20, int64(c.Limits.SSEEventBytes))
	c.Limits.ObserverBytes = min(1<<20, c.Limits.EventBytes, int(c.Limits.JSONBytes))
	c.Limits.ResponseBytes, c.Limits.EventBytes = 0, 0
	c.Database.URLEnv = "DATABASE_URL"
	c.Admin.ReadKeyEnv = "GATEWAY_READ_KEY"
	c.Retry.MaxAttempts = 2
	c.Retry.Policy = "only_proven_not_sent"
	c.Breaker = BreakerPolicy{3, 30 * time.Second, 30 * time.Second, 300 * time.Second}
	names := slices.Sorted(maps.Keys(old.Models))
	c.Applications = []Application{{ID: application, Models: names, Limits: AppLimits{c.Limits.MaxActiveHandlers, c.Limits.MaxInflight, c.Limits.RequestsPerMinute}}}
	enabled := true
	key := GatewayKey{ID: "legacy-main", App: application, Env: "GATEWAY_API_KEY", Enabled: &enabled, Scopes: []string{"inference:invoke"}, Models: names}
	c.GatewayKeys = []GatewayKey{key}
	if previous {
		key.ID = "legacy-previous"
		key.Env = "GATEWAY_PREVIOUS_API_KEY"
		c.GatewayKeys = append(c.GatewayKeys, key)
	}
	protocols := map[string]string{}
	c.Channels = slices.Clone(old.Channels)
	for i := range c.Channels {
		ch := &c.Channels[i]
		protocol := ch.Protocol
		if protocol == "codex" {
			if old.Limits.ResponseBytes != int64(old.Limits.EventBytes) {
				c.Limits.CodexTerminalBytes = int(old.Limits.ResponseBytes)
				c.Limits.SSEBytes = max(c.Limits.SSEBytes, old.Limits.ResponseBytes)
			}
			ch.Provider = "codex"
			ch.Credentials.Type = "oauth"
			ch.Credentials.File = ch.CredentialFile
			protocol = "responses"
		} else {
			ch.Provider = "openai_compatible"
			ch.Credentials.Type = "api_key"
			ch.Credentials.SecretEnv = ch.APIKeyEnv
		}
		ch.Protocols = []string{protocol}
		protocols[ch.ID] = protocol
		ch.APIKeyEnv, ch.CredentialFile, ch.Protocol = "", "", ""
	}
	for _, name := range names {
		model := old.Models[name]
		p := model.Pricing
		p.ID = name
		p.Version = "1"
		if p.Basis == "api" {
			p.Basis = "token"
			p.Strategy = "flat"
			if p.InputPricing == "cached" {
				p.Strategy = "openai_cache"
				p.Read = p.Cached
			}
			p.Cached, p.InputPricing = "", ""
		}
		c.Profiles = append(c.Profiles, p)
		r := Route{Alias: name, Protocol: protocols[model.Channels[0]], Caps: []string{"text"}}
		if model.Stream {
			r.Caps = append(r.Caps, "streaming")
		}
		if model.Tools {
			r.Caps = append(r.Caps, "function_calling")
		}
		if model.StructuredOutput {
			r.Caps = append(r.Caps, "structured_output")
		}
		if model.Pricing.Basis == "subscription" {
			r.Caps = append(r.Caps, "reasoning_passthrough")
		}
		if r.Protocol == "responses" {
			r.State = "client_history_only"
		}
		for _, id := range model.Channels {
			r.Candidates = append(r.Candidates, Binding{Channel: id, Model: model.Model, Caps: r.Caps, Price: p.ID})
		}
		c.Routes = append(c.Routes, r)
	}
	output, err := yaml.Marshal(c)
	if err != nil {
		return nil, err
	}
	if _, err := parseConfig(output); err != nil {
		return nil, fmt.Errorf("cannot preserve legacy config in v2: %w", err)
	}
	return output, nil
}
