package gateway

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"slices"
	"strings"
)

// Decode top-level fields as they arrive so the socket deadline can follow the
// selected model while the remainder of the request is still being uploaded.
func readGenerationFields(body io.Reader, onModel func(json.RawMessage) error) (object, error) {
	d := json.NewDecoder(body)
	first, err := d.Token()
	if err != nil {
		return nil, err
	}
	if first != json.Delim('{') {
		return nil, fmt.Errorf("expected an object")
	}
	fields := object{}
	for d.More() {
		token, err := d.Token()
		if err != nil {
			return nil, err
		}
		key := token.(string) // Inside an object the decoder requires a quoted key.
		if _, exists := fields[key]; exists {
			return nil, fmt.Errorf("duplicate field")
		}
		var raw json.RawMessage
		if err := d.Decode(&raw); err != nil {
			return nil, err
		}
		if (raw[0] == '{' || raw[0] == '[') && !uniqueJSON(raw) {
			return nil, fmt.Errorf("invalid nested object or array")
		}
		fields[key] = raw
		if key == "model" {
			if err := onModel(raw); err != nil {
				return nil, err
			}
		}
	}
	if _, err := d.Token(); err != nil {
		return nil, err
	}
	if _, err := d.Token(); err != io.EOF {
		if err != nil {
			return nil, err
		}
		return nil, fmt.Errorf("unexpected value after request")
	}
	return fields, nil
}

// Each value starts one level below the request object.
func uniqueJSON(body []byte) bool {
	d := json.NewDecoder(bytes.NewReader(body))
	d.UseNumber()
	var value func(int) bool
	value = func(depth int) bool {
		if depth > 128 {
			return false
		}
		tok, err := d.Token()
		if err != nil {
			return false
		}
		switch tok {
		case json.Delim('{'):
			seen := map[string]bool{}
			for d.More() {
				k, e := d.Token()
				key, ok := k.(string)
				if e != nil || !ok || seen[key] {
					return false
				}
				seen[key] = true
				if !value(depth + 1) {
					return false
				}
			}
		case json.Delim('['):
			for d.More() {
				if !value(depth + 1) {
					return false
				}
			}
		default:
			return true
		}
		_, err = d.Token()
		return err == nil
	}
	if !value(1) {
		return false
	}
	_, err := d.Token()
	return err == io.EOF
}
func onlyKeys(fields object, allowed ...string) bool {
	for k := range fields {
		if !slices.Contains(allowed, k) {
			return false
		}
	}
	return true
}
func validateFields(f map[string]json.RawMessage, protocol string, m Model) error {
	allowed := " model stream tools tool_choice metadata "
	switch protocol {
	case "chat_completions":
		allowed += "messages temperature top_p max_tokens max_completion_tokens stop frequency_penalty presence_penalty seed user n response_format stream_options parallel_tool_calls logit_bias logprobs top_logprobs reasoning_effort "
	case "responses", "codex":
		allowed += "input instructions store background previous_response_id conversation text temperature top_p max_output_tokens parallel_tool_calls truncation reasoning include user "
	case "anthropic_messages":
		allowed += "messages system max_tokens stop_sequences temperature top_p top_k thinking "
	}
	keys := strings.Fields(allowed)
	for k := range f {
		if !slices.Contains(keys, k) {
			return fmt.Errorf("unsupported top-level field")
		}
	}
	if !m.Reasoning && (f["reasoning"] != nil || f["include"] != nil || f["thinking"] != nil || f["reasoning_effort"] != nil) {
		return fmt.Errorf("reasoning disabled on this route")
	}
	if raw := f["include"]; raw != nil {
		var items []string
		if json.Unmarshal(raw, &items) != nil {
			return fmt.Errorf("invalid include")
		}
		for _, s := range items {
			if s != "reasoning.encrypted_content" {
				return fmt.Errorf("unsupported include")
			}
		}
	}
	return nil
}

// Reject malformed generation parameters before reserving model capacity.
func validateParameters(fields object, protocol string) error {
	for key, raw := range fields {
		if string(raw) == "null" && protocol != "anthropic_messages" {
			continue // OpenAI clients can send null for optional parameters.
		}
		switch key {
		case "temperature", "top_p", "frequency_penalty", "presence_penalty":
			var n *float64
			if json.Unmarshal(raw, &n) != nil || n == nil {
				return fmt.Errorf("%s must be a number", key)
			}
			switch key {
			case "temperature":
				maximum := 2.0
				if protocol == "anthropic_messages" {
					maximum = 1
				}
				if *n < 0 || *n > maximum {
					return fmt.Errorf("temperature must be between 0 and %g", maximum)
				}
			case "top_p":
				if *n < 0 || *n > 1 {
					return fmt.Errorf("top_p must be between 0 and 1")
				}
			default:
				if *n < -2 || *n > 2 {
					return fmt.Errorf("%s must be between -2 and 2", key)
				}
			}
		case "top_k", "seed", "top_logprobs":
			var n *int64
			if json.Unmarshal(raw, &n) != nil || n == nil {
				return fmt.Errorf("%s must be an integer", key)
			}
		case "logprobs", "parallel_tool_calls":
			if string(raw) != "true" && string(raw) != "false" {
				return fmt.Errorf("%s must be a boolean", key)
			}
		case "user", "reasoning_effort", "truncation", "instructions":
			if raw[0] != '"' {
				return fmt.Errorf("%s must be a string", key)
			}
		case "metadata", "reasoning", "thinking", "stream_options", "logit_bias":
			if raw[0] != '{' {
				return fmt.Errorf("%s must be an object", key)
			}
		case "stop", "stop_sequences":
			if key == "stop" && raw[0] == '"' {
				continue
			}
			var stops []*string
			if json.Unmarshal(raw, &stops) != nil || stops == nil || slices.Contains(stops, nil) {
				return fmt.Errorf("%s must contain strings", key)
			}
		}
	}
	return nil
}

type object = map[string]json.RawMessage

func rawString(v json.RawMessage) string { var s string; _ = json.Unmarshal(v, &s); return s }
func validateMessages(f object, m Model) error {
	if f["max_tokens"] == nil {
		return fmt.Errorf("positive max_tokens required")
	}
	var tools []object
	if raw := f["tools"]; raw != nil {
		if json.Unmarshal(raw, &tools) != nil {
			return fmt.Errorf("invalid tools")
		}
		if len(tools) > 0 && !m.Tools {
			return fmt.Errorf("tools disabled")
		}
		for _, t := range tools {
			if !onlyKeys(t, "type", "name", "description", "input_schema", "cache_control", "strict") || t["type"] != nil && rawString(t["type"]) != "custom" || rawString(t["name"]) == "" || len(t["input_schema"]) == 0 {
				return fmt.Errorf("only client-defined tools are supported")
			}
		}
	}
	if choice := f["tool_choice"]; choice != nil {
		var c object
		if json.Unmarshal(choice, &c) != nil || !onlyKeys(c, "type", "name", "disable_parallel_tool_use") {
			return fmt.Errorf("invalid tool_choice")
		}
		if rawString(c["type"]) != "none" && !m.Tools {
			return fmt.Errorf("tools disabled")
		}
		switch rawString(c["type"]) {
		case "auto", "any", "none":
		case "tool":
			if rawString(c["name"]) == "" {
				return fmt.Errorf("expected tool name")
			}
		default:
			return fmt.Errorf("unsupported tool choice")
		}
	}
	if s := f["system"]; s != nil && !anthropicText(s) {
		return fmt.Errorf("system requires inline text")
	}
	var msgs []object
	if json.Unmarshal(f["messages"], &msgs) != nil || len(msgs) == 0 {
		return fmt.Errorf("messages required")
	}
	for _, msg := range msgs {
		role := rawString(msg["role"])
		if !onlyKeys(msg, "role", "content") || role != "user" && role != "assistant" {
			return fmt.Errorf("invalid role")
		}
		raw := msg["content"]
		if len(raw) > 0 && raw[0] == '"' {
			continue
		}
		var blocks []object
		if json.Unmarshal(raw, &blocks) != nil || len(blocks) == 0 {
			return fmt.Errorf("invalid content")
		}
		for _, b := range blocks {
			switch rawString(b["type"]) {
			case "text":
				if !onlyKeys(b, "type", "text", "cache_control", "citations") || (len(b["text"]) == 0 || b["text"][0] != '"') {
					return fmt.Errorf("text missing")
				}
			case "tool_use":
				if !onlyKeys(b, "type", "id", "name", "input", "cache_control") || !m.Tools || role != "assistant" || rawString(b["id"]) == "" || rawString(b["name"]) == "" || len(b["input"]) == 0 || b["input"][0] != '{' {
					return fmt.Errorf("invalid tool_use")
				}
			case "tool_result":
				if !onlyKeys(b, "type", "tool_use_id", "content", "is_error", "cache_control") || !m.Tools || role != "user" || rawString(b["tool_use_id"]) == "" || b["content"] != nil && !anthropicText(b["content"]) {
					return fmt.Errorf("invalid tool_result")
				}
			case "thinking", "redacted_thinking":
				if !onlyKeys(b, "type", "thinking", "signature", "data") || !m.Reasoning || role != "assistant" {
					return fmt.Errorf("thinking history disabled")
				}
			default:
				return fmt.Errorf("unsupported content block")
			}
		}
	}
	return nil
}
func anthropicText(raw json.RawMessage) bool {
	if len(raw) > 0 && raw[0] == '"' {
		return true
	}
	var blocks []object
	if json.Unmarshal(raw, &blocks) != nil || blocks == nil {
		return false
	}
	for _, b := range blocks {
		if !onlyKeys(b, "type", "text", "cache_control") || rawString(b["type"]) != "text" || (len(b["text"]) == 0 || b["text"][0] != '"') {
			return false
		}
	}
	return true
}
