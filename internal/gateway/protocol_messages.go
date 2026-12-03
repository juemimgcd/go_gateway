package gateway

import (
	"encoding/json"
	"errors"
	"time"
)

func (o *observer) messageStop(reason string) {
	switch reason {
	case "end_turn", "stop_sequence", "tool_use", "refusal":
		o.outcome = "completed"
	case "max_tokens", "model_context_window_exceeded":
		o.outcome = "incomplete"
		o.reason = reason
	default:
		o.err = errors.New("unknown Messages stop_reason")
	}
}
func (o *observer) finishMessage(body []byte) {
	var m struct {
		Type, Model, Role string
		Content           []object
		Stop              string `json:"stop_reason"`
		Usage             json.RawMessage
	}
	if json.Unmarshal(body, &m) != nil || m.Type != "message" || m.Role != "assistant" || m.Content == nil {
		return
	}
	o.reportedModel = m.Model
	o.observeMessageUsage(m.Usage, true)
	o.messageStop(m.Stop)
}
func (o *observer) messageEvent(name string, data []byte) string {
	if len(data) == 0 {
		return ""
	}
	var e struct {
		Type  string
		Error struct {
			Type string `json:"type"`
		} `json:"error"`
		Index   *int
		Message struct {
			Model string
			Usage json.RawMessage
		}
		Block struct{ Type, Text string } `json:"content_block"`
		Delta object
		Usage json.RawMessage
	}
	if json.Unmarshal(data, &e) != nil || name != "" && name != e.Type {
		o.err = errors.New("invalid Messages event")
		return ""
	}
	bad := func() { o.err = errors.New("invalid Messages event sequence") }
	switch e.Type {
	case "ping":
	case "error":
		if e.Error.Type == "rate_limit_error" {
			o.providerErrorCode = e.Error.Type
		}
		o.outcome = "failed"
	case "message_start":
		if o.messageStarted {
			bad()
			break
		}
		o.unobservedTerminal = false
		o.messageStarted = true
		o.skippedEvent = false
		o.reportedModel = e.Message.Model
		o.observeMessageUsage(e.Message.Usage, false)
	case "content_block_start":
		if e.Index == nil || *e.Index < 0 || e.Block.Type == "" || !o.skippedEvent && (!o.messageStarted || o.blockOpen || *e.Index != o.nextBlock) {
			bad()
			break
		}
		o.unobservedTerminal = false
		o.messageStarted = true
		o.skippedEvent = false
		o.nextBlock = *e.Index + 1
		o.blockOpen = true
		if o.firstOutput.IsZero() && (e.Block.Text != "" || e.Block.Type == "tool_use") {
			o.firstOutput = time.Now()
		}
	case "content_block_delta", "content_block_stop":
		if e.Index == nil || *e.Index < 0 || !o.skippedEvent && (!o.blockOpen || *e.Index != o.nextBlock-1) {
			bad()
			break
		}
		o.unobservedTerminal = false
		o.messageStarted = true
		o.skippedEvent = false
		o.nextBlock = *e.Index + 1
		o.blockOpen = e.Type == "content_block_delta"
		if o.blockOpen && o.firstOutput.IsZero() && (nonemptyText(e.Delta["text"]) || nonemptyText(e.Delta["partial_json"]) || nonemptyText(e.Delta["thinking"])) {
			o.firstOutput = time.Now()
		}
	case "message_delta":
		if !o.skippedEvent && (!o.messageStarted || o.blockOpen) {
			bad()
			break
		}
		o.unobservedTerminal = false
		o.messageStarted = true
		o.blockOpen = false
		if reason := rawString(e.Delta["stop_reason"]); reason != "" {
			o.finishReason = reason
			o.skippedEvent = false
		}
		o.observeMessageUsage(e.Usage, o.finishReason != "")
	case "message_stop":
		if o.skippedEvent && o.finishReason == "" {
			o.outcome = "unknown"
			break
		}
		if !o.messageStarted || o.blockOpen || o.finishReason == "" {
			bad()
			break
		}
		o.messageStop(o.finishReason)
	}
	return ""
}

func (o *observer) observeMessageUsage(raw json.RawMessage, finalOutput bool) {
	if o.messageUsage == nil {
		o.messageUsage = object{}
	}
	var delta object
	if len(raw) > 0 && json.Unmarshal(raw, &delta) != nil {
		// A malformed cumulative update cannot confirm the previous output count.
		delete(o.messageUsage, "output_tokens")
		o.usage = messagesUsage(o.messageUsage)
		o.usage.Invalid = true
		return
	}
	if !finalOutput {
		// The start count and intermediate deltas can precede more generated tokens.
		delete(delta, "output_tokens")
	}
	for _, k := range []string{"input_tokens", "output_tokens", "service_tier", "cache_creation", "cache_creation_input_tokens", "cache_read_input_tokens"} {
		if v := delta[k]; v != nil {
			o.messageUsage[k] = v
		}
	}
	o.tier = rawString(o.messageUsage["service_tier"])
	o.usage = messagesUsage(o.messageUsage)
}
