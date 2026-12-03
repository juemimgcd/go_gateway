package gateway

import (
	"encoding/json"
	"fmt"
	"math"
	"slices"
)

func (p Pricing) validateProfile() error {
	if p.InputPricing != "" || p.Cached != "" {
		return fmt.Errorf("legacy pricing fields in v2 profile")
	}
	if p.Applies.Max != nil && *p.Applies.Max < 0 {
		return fmt.Errorf("negative input threshold")
	}
	if p.Basis == "subscription" || p.Basis == "unpriced" {
		if p.Strategy+p.Currency+p.Input+p.Output+p.Read+p.Write5+p.Write1 != "" {
			return fmt.Errorf("non-token profile has prices")
		}
		return nil
	}
	if p.Basis != "token" || !currencyCode.MatchString(p.Currency) || !decimalPrice.MatchString(p.Input) || !decimalPrice.MatchString(p.Output) {
		return fmt.Errorf("invalid token price or currency")
	}
	switch p.Strategy {
	case "flat":
		if p.Read+p.Write5+p.Write1 != "" {
			return fmt.Errorf("flat price cannot include cache prices")
		}
	case "openai_cache", "anthropic_cache":
		if !decimalPrice.MatchString(p.Read) || p.Strategy == "openai_cache" && p.Write5+p.Write1 != "" {
			return fmt.Errorf("invalid cache price")
		}
		for _, v := range []string{p.Write5, p.Write1} {
			if v != "" && !decimalPrice.MatchString(v) {
				return fmt.Errorf("invalid TTL price")
			}
		}
	default:
		return fmt.Errorf("unknown pricing strategy")
	}
	return nil
}
func (u *Usage) calculate(p Pricing, model, reported, tier string) {
	u.CostStatus = "unknown"
	switch {
	case p.Basis == "subscription":
		u.CostStatus = "subscription"
		return
	case p.Basis == "unpriced":
		u.UnknownReason = "unpriced"
		return
	case u.Invalid:
		u.UnknownReason = "invalid_usage"
		return
	case p.Applies.Models != nil && !slices.Contains(p.Applies.Models, reported) || reported != "" && reported != model && !slices.Contains(p.Applies.Models, reported):
		u.UnknownReason = "reported_model"
		return
	case p.Applies.Tiers != nil && !slices.Contains(p.Applies.Tiers, tier) || p.Applies.Tiers == nil && tier != "" && tier != "default":
		u.UnknownReason = "service_tier"
		return
	case p.Applies.Max != nil && (u.Input == nil || *u.Input > *p.Applies.Max):
		u.UnknownReason = "input_range"
		return
	}
	if p.Basis == "token" {
		p.InputPricing = p.Strategy
		p.Cached = p.Read
	}
	u.price(p)
	if u.Cost != nil {
		u.CostStatus = "calculated"
	} else {
		u.UnknownReason = "usage_price_or_numeric_range"
	}
}
func usageSnapshot(fields object, counts []string, details map[string][]string) json.RawMessage {
	// Keep only numeric counter fields. Raw provider extensions can contain arbitrary text.
	safe := object{}
	for _, k := range counts {
		var count *int64
		if json.Unmarshal(fields[k], &count) == nil && count != nil {
			safe[k] = fields[k]
		}
	}
	for k, keys := range details {
		var nested object
		if json.Unmarshal(fields[k], &nested) != nil {
			continue
		}
		values := object{}
		for _, key := range keys {
			if usageInt(nested[key]) != nil {
				values[key] = nested[key]
			}
		}
		if len(values) > 0 {
			safe[k], _ = json.Marshal(values)
		}
	}
	b, _ := json.Marshal(safe)
	return b
}
func usageInt(raw json.RawMessage) *int64 {
	var n *int64
	if json.Unmarshal(raw, &n) != nil || n == nil || *n < 0 {
		return nil
	}
	return n
}
func messagesUsage(f object) Usage {
	u := Usage{Source: "unknown", Uncached: usageInt(f["input_tokens"]), Cached: usageInt(f["cache_read_input_tokens"]), Write: usageInt(f["cache_creation_input_tokens"]), Output: usageInt(f["output_tokens"])}
	var ttl object
	_ = json.Unmarshal(f["cache_creation"], &ttl)
	u.Write5, u.Write1 = usageInt(ttl["ephemeral_5m_input_tokens"]), usageInt(ttl["ephemeral_1h_input_tokens"])
	if u.Uncached != nil && u.Cached != nil && u.Write != nil {
		n := *u.Uncached
		if *u.Cached > math.MaxInt64-n || *u.Write > math.MaxInt64-n-*u.Cached {
			u.Invalid = true
		} else {
			n += *u.Cached + *u.Write
			u.Input = &n
		}
	}
	if u.Write != nil {
		switch {
		case u.Write5 != nil && *u.Write5 > *u.Write:
			u.Invalid = true
		case u.Write1 != nil && *u.Write1 > *u.Write:
			u.Invalid = true
		case u.Write5 != nil && u.Write1 != nil && *u.Write1 != *u.Write-*u.Write5:
			u.Invalid = true
		}
	}
	for _, count := range []struct {
		raw   json.RawMessage
		value *int64
	}{{f["input_tokens"], u.Uncached}, {f["output_tokens"], u.Output}, {f["cache_creation_input_tokens"], u.Write}, {f["cache_read_input_tokens"], u.Cached}, {ttl["ephemeral_5m_input_tokens"], u.Write5}, {ttl["ephemeral_1h_input_tokens"], u.Write1}} {
		if len(count.raw) > 0 && string(count.raw) != "null" && count.value == nil {
			u.Invalid = true
		}
	}
	u.Raw = usageSnapshot(f, []string{"input_tokens", "cache_read_input_tokens", "cache_creation_input_tokens", "output_tokens"}, map[string][]string{"cache_creation": {"ephemeral_5m_input_tokens", "ephemeral_1h_input_tokens"}})
	if u.Input != nil && u.Output != nil && !u.Invalid {
		u.Source = "provider"
	}
	return u
}
