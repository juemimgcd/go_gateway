package gateway

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math/big"
	"regexp"
	"strings"
	"time"
)

var decimalPrice = regexp.MustCompile(`^(0|[1-9][0-9]{0,10})(\.[0-9]{1,9})?$`)
var currencyCode = regexp.MustCompile(`^[A-Z]{3}$`)

func (p Pricing) validate() error {
	if p.Basis == "subscription" {
		if p.Input != "" || p.Output != "" || p.Cached != "" || p.Currency != "" {
			return fmt.Errorf("subscription usage has no verified per-token charge; omit price and currency")
		}
		return nil
	}
	if p.Basis != "api" || !currencyCode.MatchString(p.Currency) {
		return fmt.Errorf("API pricing requires basis=api and a three-letter currency")
	}
	for _, value := range []string{p.Input, p.Output, p.Cached} {
		if !decimalPrice.MatchString(value) {
			return fmt.Errorf("prices must be nonnegative decimal strings with at most nine decimal places")
		}
	}
	return nil
}

type Usage struct {
	Input  *int64          `json:"input_tokens"`
	Output *int64          `json:"output_tokens"`
	Cached *int64          `json:"cached_input_tokens"`
	Raw    json.RawMessage `json:"usage_raw"`
	Source string          `json:"usage_source"`
	Cost   *string         `json:"cost"`
}

func (u *Usage) price(p Pricing) {
	if p.Basis == "subscription" || u.Input == nil || u.Output == nil || u.Cached == nil {
		return
	}
	total := new(big.Rat)
	for _, term := range []struct {
		tokens int64
		price  string
	}{{*u.Input - *u.Cached, p.Input}, {*u.Output, p.Output}, {*u.Cached, p.Cached}} {
		price, _ := new(big.Rat).SetString(term.price)
		total.Add(total, new(big.Rat).Mul(new(big.Rat).SetInt64(term.tokens), price))
	}
	total.Quo(total, big.NewRat(1_000_000, 1))
	// NUMERIC(20,9) has eleven integral digits.
	if total.Cmp(new(big.Rat).SetInt(new(big.Int).Exp(big.NewInt(10), big.NewInt(11), nil))) >= 0 {
		return
	}
	cost := total.FloatString(9)
	u.Cost = &cost
}

func parseUsage(raw json.RawMessage, chat bool) Usage {
	u := Usage{Source: "unknown"}
	if len(raw) == 0 || bytes.Equal(raw, []byte("null")) {
		return u
	}
	var fields map[string]json.RawMessage
	if json.Unmarshal(raw, &fields) != nil {
		return u
	}
	input, output, details := "input_tokens", "output_tokens", "input_tokens_details"
	if chat {
		input, output, details = "prompt_tokens", "completion_tokens", "prompt_tokens_details"
	}
	read := func(raw json.RawMessage) *int64 {
		var value *int64
		if json.Unmarshal(raw, &value) != nil || value == nil || *value < 0 {
			return nil
		}
		return value
	}
	u.Input, u.Output = read(fields[input]), read(fields[output])
	var inputDetails map[string]json.RawMessage
	if json.Unmarshal(fields[details], &inputDetails) == nil {
		u.Cached = read(inputDetails["cached_tokens"])
	}
	// An absent cache breakdown is unknown; it must not silently become zero.
	if u.Cached != nil && (u.Input == nil || *u.Cached > *u.Input) {
		u.Cached = nil
	}
	u.Raw = append(json.RawMessage(nil), raw...)
	if u.Input != nil && u.Output != nil {
		u.Source = "provider"
	}
	return u
}

type Attempt struct {
	Number            int     `json:"attempt_no"`
	Channel           string  `json:"channel"`
	ProviderRequestID string  `json:"provider_request_id"`
	Outcome           string  `json:"outcome"`
	IncompleteReason  string  `json:"incomplete_reason,omitempty"`
	ErrorType         string  `json:"error_type"`
	Status            int     `json:"http_status"`
	ResponseStarted   bool    `json:"response_started"`
	DurationMS        int64   `json:"duration_ms"`
	Usage             Usage   `json:"usage"`
	Pricing           Pricing `json:"pricing_snapshot"`
}

type Record struct {
	ID            string    `json:"request_id"`
	RunID         string    `json:"run_id"`
	Alias         string    `json:"alias"`
	Model         string    `json:"model"`
	ConfigVersion string    `json:"config_version"`
	Outcome       string    `json:"outcome"`
	ErrorType     string    `json:"error_type"`
	Status        int       `json:"http_status"`
	DurationMS    int64     `json:"duration_ms"`
	CreatedAt     time.Time `json:"created_at"`
	Attempts      []Attempt `json:"attempts"`
}

type observer struct {
	chat        bool
	codex       bool
	limit       int
	buffer      []byte
	dropping    bool
	usage       Usage
	outcome     string
	reason      string
	final       json.RawMessage
	firstOutput time.Time
}

// API JSON responses are forwarded even when too large to observe.
func (o *observer) feed(p []byte) {
	if !o.dropping && len(o.buffer)+len(p) <= o.limit {
		o.buffer = append(o.buffer, p...)
		return
	}
	o.dropping = true
	o.buffer = nil
}

type responseState struct {
	Status            string          `json:"status"`
	Usage             json.RawMessage `json:"usage"`
	IncompleteDetails struct {
		Reason string `json:"reason"`
	} `json:"incomplete_details"`
}

func (o *observer) responseEnd(response responseState) {
	switch response.Status {
	case "completed", "incomplete", "failed", "cancelled":
		o.outcome = response.Status
		o.reason = response.IncompleteDetails.Reason
		o.usage = parseUsage(response.Usage, false)
	}
}

// A nonempty return value requests normalization of a Codex terminal event.
func (o *observer) event(data []byte) string {
	if o.chat && bytes.Equal(data, []byte("[DONE]")) {
		o.outcome = "completed"
		return ""
	}
	var v struct {
		Type     string          `json:"type"`
		Usage    json.RawMessage `json:"usage"`
		Response json.RawMessage `json:"response"`
		Choices  []struct {
			Delta  map[string]json.RawMessage `json:"delta"`
			Finish *string                    `json:"finish_reason"`
		} `json:"choices"`
	}
	if json.Unmarshal(data, &v) != nil {
		return ""
	}
	if o.chat {
		if len(v.Usage) > 0 && string(v.Usage) != "null" {
			o.usage = parseUsage(v.Usage, true)
		}
		for _, choice := range v.Choices {
			if len(choice.Delta["content"]) > 2 || len(choice.Delta["tool_calls"]) > 0 {
				if o.firstOutput.IsZero() {
					o.firstOutput = time.Now()
				}
			}
		}
		return ""
	}
	if strings.HasSuffix(v.Type, ".delta") && o.firstOutput.IsZero() {
		o.firstOutput = time.Now()
	}
	switch v.Type {
	case "error":
		o.outcome = "failed"
	case "response.completed", "response.incomplete", "response.failed", "response.done":
		if v.Type == "response.done" && !o.codex {
			return ""
		}
		var response *responseState
		if err := json.Unmarshal(v.Response, &response); err != nil || response == nil {
			return ""
		}
		normalizedStatus := response.Status == ""
		if normalizedStatus {
			response.Status = strings.TrimPrefix(v.Type, "response.")
			if v.Type == "response.done" {
				// The Codex SDK also treats a done envelope with no status as a stop.
				response.Status = "completed"
			}
		}
		o.responseEnd(*response)
		if o.outcome != "" {
			o.final = v.Response
			if normalizedStatus && o.codex {
				var fields map[string]json.RawMessage
				_ = json.Unmarshal(v.Response, &fields)
				fields["status"], _ = json.Marshal(o.outcome)
				o.final, _ = json.Marshal(fields)
			}
			if v.Type == "response.done" || (normalizedStatus && o.codex) {
				if o.outcome == "cancelled" {
					return "response.failed"
				}
				return "response." + o.outcome
			}
		}
	}
	return ""
}

func (o *observer) finish() {
	if o.dropping {
		return
	}
	var v struct {
		responseState
		Choices []struct {
			Finish *string `json:"finish_reason"`
		} `json:"choices"`
	}
	if json.Unmarshal(o.buffer, &v) != nil {
		return
	}
	if !o.chat {
		o.responseEnd(v.responseState)
		return
	}
	o.usage = parseUsage(v.Usage, true)
	if len(v.Choices) == 0 {
		return
	}
	for _, choice := range v.Choices {
		if choice.Finish == nil {
			return
		}
	}
	o.outcome = "completed"
}
