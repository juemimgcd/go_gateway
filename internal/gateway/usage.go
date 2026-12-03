package gateway

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"regexp"
	"strings"
	"time"
)

var decimalPrice = regexp.MustCompile(`^(0|[1-9][0-9]{0,10})(\.[0-9]{1,9})?$`)
var currencyCode = regexp.MustCompile(`^[A-Z]{3}$`)

func (p Pricing) validate() error {
	if p.Basis == "subscription" {
		if p.InputPricing != "" || p.Input != "" || p.Output != "" || p.Cached != "" || p.Currency != "" {
			return fmt.Errorf("subscription usage has no verified per-token charge; omit price and currency")
		}
		return nil
	}
	if p.Basis != "api" || !currencyCode.MatchString(p.Currency) {
		return fmt.Errorf("API pricing requires basis=api and a three-letter currency")
	}
	prices := []string{p.Input, p.Output}
	switch p.InputPricing {
	case "flat":
		if p.Cached != "" {
			return fmt.Errorf("flat pricing cannot specify a cached price")
		}
	case "cached":
		prices = append(prices, p.Cached)
	default:
		return fmt.Errorf("input_pricing must be flat or cached")
	}
	for _, value := range prices {
		if !decimalPrice.MatchString(value) {
			return fmt.Errorf("prices must be nonnegative decimal strings with at most nine decimal places")
		}
	}
	return nil
}

type Usage struct {
	Uncached      *int64          `json:"input_uncached"`
	Write         *int64          `json:"cache_write_input"`
	Write5        *int64          `json:"cache_write_5m"`
	Write1        *int64          `json:"cache_write_1h"`
	Reasoning     *int64          `json:"reasoning_output"`
	Invalid       bool            `json:"invalid,omitempty"`
	CostStatus    string          `json:"cost_status"`
	UnknownReason string          `json:"unknown_reason,omitempty"`
	Input         *int64          `json:"input_total"`
	Output        *int64          `json:"output_total"`
	Cached        *int64          `json:"cache_read_input"`
	Raw           json.RawMessage `json:"raw_usage"`
	Source        string          `json:"usage_source"`
	Cost          *string         `json:"calculated_cost"`
}

func (u *Usage) price(p Pricing) {
	if p.Basis == "subscription" || p.Basis == "unpriced" || u.Invalid || u.Input == nil || u.Output == nil {
		return
	}
	term := func(tokens int64, rate string) *big.Rat {
		price, _ := new(big.Rat).SetString(rate)
		return price.Mul(price, new(big.Rat).SetInt64(tokens))
	}
	input := *u.Input
	total := term(*u.Output, p.Output)
	if p.InputPricing != "flat" {
		if u.Cached == nil {
			return
		}
		total.Add(total, term(*u.Cached, p.Cached))
		input -= *u.Cached
	}
	if p.Strategy == "anthropic_cache" {
		if u.Uncached == nil || u.Write == nil {
			return
		}
		input = *u.Uncached
		if *u.Write > 0 {
			if u.Write5 == nil || u.Write1 == nil {
				return
			}
			for _, v := range []struct {
				count int64
				rate  string
			}{{*u.Write5, p.Write5}, {*u.Write1, p.Write1}} {
				if v.count != 0 {
					if v.rate == "" {
						return
					}
					total.Add(total, term(v.count, v.rate))
				}
			}
		}
	}
	total.Add(total, term(input, p.Input))
	cost := total.Quo(total, big.NewRat(1_000_000, 1)).FloatString(9)
	if strings.IndexByte(cost, '.') > 11 {
		return
	}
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
		n := usageInt(raw)
		if n == nil && len(raw) > 0 && string(raw) != "null" {
			u.Invalid = true
		}
		return n
	}
	u.Input, u.Output = read(fields[input]), read(fields[output])
	var inputDetails map[string]json.RawMessage
	if json.Unmarshal(fields[details], &inputDetails) == nil {
		u.Cached = read(inputDetails["cached_tokens"])
	}
	// An absent cache breakdown is unknown; it must not silently become zero.
	if u.Cached != nil && u.Input != nil && *u.Cached > *u.Input {
		u.Invalid = true
		u.Cached = nil
	}
	if u.Input != nil && u.Cached != nil {
		n := *u.Input - *u.Cached
		u.Uncached = &n
	}
	outputDetails := "output_tokens_details"
	if chat {
		outputDetails = "completion_tokens_details"
	}
	var out map[string]json.RawMessage
	_ = json.Unmarshal(fields[outputDetails], &out)
	u.Reasoning = read(out["reasoning_tokens"])
	if u.Reasoning != nil && u.Output != nil && *u.Reasoning > *u.Output {
		u.Invalid = true
	}
	u.Raw = usageSnapshot(fields, []string{input, output}, map[string][]string{details: {"cached_tokens"}, outputDetails: {"reasoning_tokens"}})

	if u.Input != nil && u.Output != nil && !u.Invalid {
		u.Source = "provider"
	}
	return u
}

type Attempt struct {
	Provider          string    `json:"provider"`
	Protocol          string    `json:"protocol"`
	StartedAt         time.Time `json:"started_at"`
	EndedAt           time.Time `json:"ended_at"`
	Model             string    `json:"upstream_model"`
	ReportedModel     string    `json:"reported_model,omitempty"`
	Execution         string    `json:"execution_state"`
	Number            int       `json:"attempt_no"`
	Channel           string    `json:"channel"`
	ProviderErrorCode string    `json:"provider_error_code,omitempty"`
	UpstreamErrorType string    `json:"upstream_error_type,omitempty"`
	ProviderRequestID string    `json:"provider_request_id"`
	Outcome           string    `json:"outcome"`
	IncompleteReason  string    `json:"incomplete_reason,omitempty"`
	ErrorType         string    `json:"error_type"`
	Status            int       `json:"http_status"`
	TerminalReceived  bool      `json:"terminal_received"`
	ResponseStarted   bool      `json:"response_started"`
	FirstOutputMS     int64     `json:"first_output_ms,omitempty"`
	DurationMS        int64     `json:"duration_ms"`
	Usage             Usage     `json:"usage"`
	Pricing           Pricing   `json:"pricing_snapshot"`
}

type Record struct {
	EndedAt        time.Time `json:"ended_at"`
	AdapterVersion string    `json:"adapter_version"`
	Transport      string    `json:"transport_status"`
	AttemptCount   int       `json:"attempt_count"`
	Application    string    `json:"application_id"`
	Key            string    `json:"key_id"`
	Protocol       string    `json:"protocol"`
	ID             string    `json:"request_id"`
	RunID          string    `json:"run_id"`
	Alias          string    `json:"alias"`
	Model          string    `json:"model"`
	ConfigVersion  string    `json:"config_version"`
	Outcome        string    `json:"outcome"`
	ErrorType      string    `json:"error_type"`
	Status         int       `json:"http_status"`
	DurationMS     int64     `json:"duration_ms"`
	CreatedAt      time.Time `json:"created_at"`
	Attempts       []Attempt `json:"attempts"`
}

type observer struct {
	messages            bool
	reportedModel, tier string
	messageStarted      bool
	blockOpen           bool
	nextBlock           int
	messageUsage        object
	skippedEvent        bool
	unobservedTerminal  bool
	chat                bool
	codex               bool
	limit               int
	finishReason        string
	providerErrorCode   string
	toolFragments       map[int]*streamTool
	toolBytesLeft       int
	toolsUnobserved     bool
	err                 error
	usage               Usage
	outcome             string
	reason              string
	final               json.RawMessage
	firstOutput         time.Time
}

type responseState struct {
	Model             string          `json:"model"`
	Tier              string          `json:"service_tier"`
	Error             json.RawMessage `json:"error"`
	Status            string          `json:"status"`
	Usage             json.RawMessage `json:"usage"`
	IncompleteDetails struct {
		Reason string `json:"reason"`
	} `json:"incomplete_details"`
}

// Keep only recognized codes in records. Provider messages may contain user input.
func (o *observer) responseError(raw json.RawMessage) {
	var detail struct {
		Code string `json:"code"`
	}
	if json.Unmarshal(raw, &detail) == nil {
		switch detail.Code {
		case "invalid_prompt", "invalid_request_error", "context_length_exceeded", "content_policy_violation",
			"invalid_image", "invalid_image_format", "invalid_base64_image", "invalid_image_url",
			"image_too_large", "image_too_small", "image_parse_error", "image_content_policy_violation",
			"unsupported_image_media_type", "empty_image_file", "failed_to_download_image", "image_file_not_found",
			"invalid_image_mode", "image_file_too_large", "image_file_too_small", "image_not_parseable",
			"rate_limit_exceeded", "server_error":
			o.providerErrorCode = detail.Code
		}
	}
	o.outcome = "failed"
}

func (o *observer) responseEnd(response responseState) {
	o.reportedModel = response.Model
	o.tier = response.Tier
	if len(response.Error) > 0 && string(response.Error) != "null" {
		o.responseError(response.Error)
		o.usage = parseUsage(response.Usage, false)
		return
	}
	switch response.Status {
	case "completed", "incomplete", "failed", "cancelled":
		o.outcome = response.Status
		o.reason = response.IncompleteDetails.Reason
		o.usage = parseUsage(response.Usage, false)
	}
}

// A nonempty return value requests normalization of a Codex terminal event.
func (o *observer) event(name string, data []byte) string {
	if o.outcome == "failed" {
		return ""
	}
	if o.messages {
		return o.messageEvent(name, data)
	}
	if name == "error" {
		var envelope struct{ Error json.RawMessage }
		if json.Unmarshal(data, &envelope) == nil && len(envelope.Error) > 0 && string(envelope.Error) != "null" {
			o.responseError(envelope.Error)
		} else {
			o.responseError(data)
		}
		return ""
	}
	if o.chat && bytes.Equal(data, []byte("[DONE]")) {
		if o.finishReason == "" && o.skippedEvent {
			o.outcome = "unknown"
		} else if o.finishReason == "" {
			o.err = io.ErrUnexpectedEOF
		} else if o.finishReason == "tool_calls" || o.finishReason == "function_call" {
			switch {
			case o.toolsUnobserved:
				o.outcome = "unknown"
			case !o.streamToolsComplete():
				o.err = fmt.Errorf("incomplete Chat tool call: %w", io.ErrUnexpectedEOF)
			default:
				o.endChoice(o.finishReason)
			}
		} else {
			o.endChoice(o.finishReason)
		}
		return ""
	}
	var v struct {
		Model       string
		ServiceTier string          `json:"service_tier"`
		Error       json.RawMessage `json:"error"`
		Delta       json.RawMessage `json:"delta"`
		Type        string          `json:"type"`
		Usage       json.RawMessage `json:"usage"`
		Response    json.RawMessage `json:"response"`
		Choices     []struct {
			Index  int          `json:"index"`
			Delta  *chatMessage `json:"delta"`
			Finish *string      `json:"finish_reason"`
		} `json:"choices"`
	}
	if len(data) == 0 {
		return ""
	}
	if json.Unmarshal(data, &v) != nil {
		o.err = errors.New("invalid SSE JSON")
		return ""
	}
	// A later generation event proves that a skipped frame was not the terminal one.
	if len(v.Choices) > 0 || (o.chat && len(v.Usage) > 0 && string(v.Usage) != "null") || strings.HasPrefix(v.Type, "response.") {
		o.unobservedTerminal = false
	}
	if v.Model != "" {
		o.reportedModel = v.Model
	}
	if v.ServiceTier != "" {
		o.tier = v.ServiceTier
	}
	if !o.chat && name != "" && name != "message" && name != v.Type {
		o.err = errors.New("SSE event name disagrees with JSON type")
		return ""
	}
	if v.Type == "error" || len(v.Error) > 0 && string(v.Error) != "null" {
		if len(v.Error) > 0 && string(v.Error) != "null" {
			o.responseError(v.Error)
		} else {
			o.responseError(data)
		}
		return ""
	}
	if o.chat {
		if len(v.Usage) > 0 && string(v.Usage) != "null" {
			o.usage = parseUsage(v.Usage, true)
		}
		for _, choice := range v.Choices {
			if choice.Index != 0 {
				o.err = errors.New("unexpected choice index")
				return ""
			}
			if choice.Finish != nil && *choice.Finish != "" {
				o.finishReason = *choice.Finish
			}
			if choice.Delta != nil {
				if len(choice.Delta.Tools) > 0 || choice.Delta.Function != nil {
					o.observeTools(choice.Delta, len(data))
				}
				if choice.Finish == nil {
					// A later choice delta precedes its finish marker. A usage-only chunk can follow it.
					o.skippedEvent = false
				}
				if o.firstOutput.IsZero() && choice.Delta.hasOutputDelta() {
					o.firstOutput = time.Now()
				}
			}
		}
		return ""
	}
	if strings.HasSuffix(v.Type, ".delta") && nonemptyText(v.Delta) && o.firstOutput.IsZero() {
		o.firstOutput = time.Now()
	}
	switch v.Type {
	case "response.completed", "response.incomplete", "response.failed", "response.cancelled", "response.done":
		if v.Type == "response.done" && !o.codex {
			o.err = errors.New("unexpected response.done")
			return ""
		}
		var response *responseState
		if err := json.Unmarshal(v.Response, &response); err != nil || response == nil {
			o.err = errors.New("terminal event lacks a response")
			return ""
		}
		if v.Type != "response.done" && response.Status != "" && v.Type != "response."+response.Status {
			o.err = errors.New("terminal event disagrees with response status")
			return ""
		}
		normalizedStatus := response.Status == ""
		if normalizedStatus && !o.codex {
			o.err = errors.New("terminal response lacks status")
			return ""
		}
		if normalizedStatus {
			response.Status = strings.TrimPrefix(v.Type, "response.")
			if v.Type == "response.done" {
				// The Codex SDK also treats a done envelope with no status as a stop.
				response.Status = "completed"
			}
		}
		o.responseEnd(*response)
		if o.outcome == "" || (response.Status == "completed" && o.outcome == "failed") {
			o.err = errors.New("invalid terminal response state")
			return ""
		}
		if o.outcome != "" {
			o.final = v.Response
			wireStatus := o.outcome
			if o.codex && wireStatus == "cancelled" {
				// The Responses SDK has a failed event but no cancelled event.
				// Keep the provider cancellation in the usage record.
				wireStatus = "failed"
			}
			if o.codex && (normalizedStatus || wireStatus != response.Status) {
				var fields map[string]json.RawMessage
				_ = json.Unmarshal(v.Response, &fields)
				fields["status"], _ = json.Marshal(wireStatus)
				o.final, _ = json.Marshal(fields)
			}
			if o.codex && (normalizedStatus || v.Type != "response."+wireStatus) {
				return "response." + wireStatus
			}
		}
	}
	return ""
}

func nonemptyText(raw json.RawMessage) bool {
	var value string
	return json.Unmarshal(raw, &value) == nil && value != ""
}

type chatFunction struct {
	Name      string `json:"name"`
	Arguments string `json:"arguments"`
}

func (f chatFunction) complete() bool {
	args := strings.TrimSpace(f.Arguments)
	return strings.TrimSpace(f.Name) != "" && strings.HasPrefix(args, "{") && json.Valid([]byte(args))
}

type chatMessage struct {
	Role     string        `json:"role"`
	Content  *string       `json:"content"`
	Refusal  *string       `json:"refusal"`
	Function *chatFunction `json:"function_call"`
	Tools    []chatTool    `json:"tool_calls"`
}

type chatTool struct {
	Index    int          `json:"index"`
	ID       string       `json:"id"`
	Type     string       `json:"type"`
	Function chatFunction `json:"function"`
}

type streamTool struct {
	id, name, args strings.Builder
	kind           string
}

func (o *observer) observeTools(delta *chatMessage, frameBytes int) {
	if o.toolsUnobserved {
		return
	}
	if o.toolFragments == nil {
		o.toolFragments = make(map[int]*streamTool)
	}
	o.toolBytesLeft -= frameBytes
	if o.toolBytesLeft < 0 {
		o.toolFragments = nil
		o.toolsUnobserved = true
		return
	}
	for _, call := range delta.Tools {
		if call.Index < 0 {
			o.err = errors.New("negative tool call index")
			return
		}
		o.appendTool(call)
	}
	if delta.Function != nil {
		// Legacy function_call has no index and cannot coexist with indexed calls.
		o.appendTool(chatTool{Index: -1, Function: *delta.Function})
	}
}

func (o *observer) appendTool(call chatTool) {
	t := o.toolFragments[call.Index]
	if t == nil {
		t = &streamTool{}
		o.toolFragments[call.Index] = t
	}
	t.id.WriteString(call.ID)
	// Some providers repeat the type on every fragment.
	if call.Type != "" && t.kind == "" {
		t.kind = call.Type
	} else if call.Type != "" && call.Type != t.kind {
		o.err = errors.New("inconsistent tool call type")
	}
	t.name.WriteString(call.Function.Name)
	t.args.WriteString(call.Function.Arguments)
}

func (o *observer) streamToolsComplete() bool {
	var msg chatMessage
	for index, t := range o.toolFragments {
		fn := chatFunction{Name: t.name.String(), Arguments: t.args.String()}
		if index == -1 {
			msg.Function = &fn
		} else {
			msg.Tools = append(msg.Tools, chatTool{ID: t.id.String(), Type: t.kind, Function: fn})
		}
	}
	return msg.matchesFinish(o.finishReason)
}

func (m *chatMessage) hasOutputDelta() bool {
	if (m.Content != nil && *m.Content != "") || (m.Refusal != nil && *m.Refusal != "") {
		return true
	}
	for _, call := range m.Tools {
		if call.ID != "" || call.Function.Name != "" || call.Function.Arguments != "" {
			return true
		}
	}
	return m.Function != nil && (m.Function.Name != "" || m.Function.Arguments != "")
}

func (m *chatMessage) matchesFinish(reason string) bool {
	if m == nil || (m.Role != "" && m.Role != "assistant") {
		return false
	}
	switch reason {
	case "stop":
		return (m.Content != nil || m.Refusal != nil) && len(m.Tools) == 0 && m.Function == nil
	case "tool_calls":
		if len(m.Tools) == 0 || m.Function != nil {
			return false
		}
		ids := make(map[string]bool, len(m.Tools))
		for _, call := range m.Tools {
			if strings.TrimSpace(call.ID) == "" || ids[call.ID] || call.Type != "function" || !call.Function.complete() {
				return false
			}
			ids[call.ID] = true
		}
		return true
	case "function_call":
		return len(m.Tools) == 0 && m.Function != nil && m.Function.complete()
	case "length", "content_filter":
		return true // An incomplete message may contain partial tool arguments.
	default:
		return false
	}
}

func (o *observer) finish(body []byte) {
	if o.messages {
		o.finishMessage(body)
		return
	}
	var v struct {
		responseState
		Choices []struct {
			Finish  string       `json:"finish_reason"`
			Index   int          `json:"index"`
			Message *chatMessage `json:"message"`
		} `json:"choices"`
	}
	if json.Unmarshal(body, &v) != nil {
		return
	}
	if !o.chat {
		o.responseEnd(v.responseState)
		return
	}
	o.reportedModel = v.Model
	o.tier = v.Tier
	o.usage = parseUsage(v.Usage, true)
	if len(v.Error) > 0 && string(v.Error) != "null" {
		o.responseError(v.Error)
		return
	}
	if len(v.Choices) != 1 {
		return
	}
	choice := v.Choices[0]
	if choice.Index == 0 && choice.Message.matchesFinish(choice.Finish) {
		o.endChoice(choice.Finish)
	}
}

func (o *observer) endChoice(reason string) {
	switch reason {
	case "stop", "tool_calls", "function_call":
		o.outcome = "completed"
	case "length", "content_filter":
		o.outcome = "incomplete"
		o.reason = reason
	default:
		o.err = errors.New("unknown Chat finish_reason")
	}
}
