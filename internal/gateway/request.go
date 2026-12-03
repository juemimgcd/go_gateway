package gateway

import (
	"bytes"
	"encoding/json"
	"errors"
	"net/http"
	"regexp"
	"slices"
	"strings"

	"time"
)

var runIDPattern = regexp.MustCompile(`^[a-zA-Z0-9._:-]{1,128}$`)

type generationRequest struct {
	Version              string
	Fields               map[string]json.RawMessage
	Alias, Protocol, Run string
	Stream               bool
	Model                Model
}

func supportedFormat(raw json.RawMessage, structured bool) bool {
	if raw == nil {
		return true
	}
	var f object
	if json.Unmarshal(raw, &f) != nil {
		return false
	}
	switch rawString(f["type"]) {
	case "text":
		return true
	case "json_schema", "json_object":
		return structured
	}
	return false
}
func (s *Server) prepareRequest(w http.ResponseWriter, r *http.Request, start, uploadDeadline time.Time) *generationRequest {
	controller := http.NewResponseController(w)
	principal := caller(r)
	protocol := map[string]string{"/v1/responses": "responses", "/v1/chat/completions": "chat_completions", "/v1/messages": "anthropic_messages"}[r.URL.Path]
	initialTotal := principal.initialReadTotal[protocol]
	if initialTotal == 0 {
		initialTotal = s.cfg.Timeouts.Total
	}
	deadline := minTime(uploadDeadline, start.Add(initialTotal))
	if err := controller.SetReadDeadline(deadline); err != nil {
		writeError(w, 500, "deadline_unavailable", "cannot set request read deadline")
		return nil
	}
	if enc := r.Header.Values("Content-Encoding"); len(enc) > 1 || len(enc) == 1 && !strings.EqualFold(enc[0], "identity") {
		w.Header().Set("Connection", "close")
		writeError(w, 415, "unsupported_content_encoding", "send uncompressed JSON")
		return nil
	}
	if r.URL.RawQuery != "" {
		w.Header().Set("Connection", "close")
		writeError(w, 400, "invalid_request", "query parameters are not supported")
		return nil
	}
	if r.ContentLength > s.cfg.Limits.RequestBytes {
		w.Header().Set("Connection", "close")
		writeError(w, 413, "request_too_large", "request exceeds size limit")
		return nil
	}
	var input struct {
		Model  string
		Stream bool
	}
	var updateDeadlineErr error
	fields, err := readGenerationFields(http.MaxBytesReader(w, r.Body, s.cfg.Limits.RequestBytes), func(raw json.RawMessage) error {
		input.Model = rawString(raw)
		if deadline.Before(uploadDeadline) && principal.models[input.Model] {
			if model, ok := s.cfg.routeIndex[routeKey{protocol, input.Model}]; ok {
				selected := minTime(uploadDeadline, start.Add(model.totalTimeout(s.cfg.Timeouts.Total)))
				if selected.After(deadline) {
					updateDeadlineErr = controller.SetReadDeadline(selected)
				}
			}
		}
		return updateDeadlineErr
	})
	if updateDeadlineErr != nil {
		writeError(w, 500, "deadline_unavailable", "cannot set model read deadline")
		return nil
	}
	if err != nil {
		var large *http.MaxBytesError
		switch {
		case isTimeout(err):
			writeError(w, 408, "request_timeout", "request body read deadline exceeded")
		case errors.As(err, &large):
			writeError(w, 413, "request_too_large", "request exceeds size limit")
		default:
			writeError(w, 400, "invalid_request", "expected one JSON object with unique keys")
		}
		return nil
	}
	if err := controller.SetReadDeadline(time.Time{}); err != nil {
		writeError(w, 500, "deadline_unavailable", "cannot clear request read deadline")
		return nil
	}
	if input.Model == "" || fields["stream"] != nil && json.Unmarshal(fields["stream"], &input.Stream) != nil {
		writeError(w, 400, "invalid_request", "expected one JSON object with a model and unique keys")
		return nil
	}
	if !principal.models[input.Model] {
		writeError(w, 403, "permission_denied", "model is outside key permissions")
		return nil
	}
	model, exists := s.cfg.routeIndex[routeKey{protocol, input.Model}]
	if s.cfg.SchemaVersion != 2 {
		model, exists = s.cfg.Models[input.Model]
		if exists {
			p := s.channels[model.Channels[0]].config.Protocol
			if p != "codex" && p != protocol || p == "codex" && protocol != "responses" {
				exists = false
			}
		}
	}
	if !exists {
		writeError(w, 400, "protocol_mismatch", "model does not support this endpoint")
		return nil
	}
	if s.channels[model.Channels[0]].config.Protocol == "codex" {
		protocol = "codex"
		if s.cfg.SchemaVersion != 2 {
			model.Reasoning = true // Legacy Codex routes implicitly supported inline reasoning.
		}
	}
	run := r.Header.Get("X-Run-ID")
	if v := r.Header.Values("X-Run-ID"); len(v) > 1 || len(v) == 1 && !runIDPattern.MatchString(run) {
		writeError(w, 400, "invalid_request", "invalid X-Run-ID")
		return nil
	}
	// Normalize supported nullable SDK parameters before checking route capabilities.
	var nullable []string
	switch protocol {
	case "chat_completions":
		nullable = []string{"frequency_penalty", "logit_bias", "logprobs", "max_completion_tokens", "max_tokens", "metadata", "n", "presence_penalty", "reasoning_effort", "seed", "stop", "stream", "stream_options", "temperature", "top_logprobs", "top_p"}
	case "responses", "codex":
		nullable = []string{"background", "conversation", "include", "instructions", "max_output_tokens", "metadata", "parallel_tool_calls", "previous_response_id", "reasoning", "store", "stream", "temperature", "top_p", "truncation"}
	}
	for _, key := range nullable {
		if string(fields[key]) == "null" {
			delete(fields, key)
		}
	}
	if err := validateFields(fields, protocol, model); err != nil {
		writeError(w, 400, "unsupported_capability", err.Error())
		return nil
	}
	if err := validateParameters(fields, protocol); err != nil {
		writeError(w, 400, "invalid_request", err.Error())
		return nil
	}
	var requested int64
	for _, k := range []string{"max_output_tokens", "max_completion_tokens", "max_tokens"} {
		if raw := fields[k]; raw != nil {
			if requested != 0 || json.Unmarshal(raw, &requested) != nil || requested < 1 {
				writeError(w, 400, "invalid_request", "expected a single positive output token limit")
				return nil
			}
		}
	}
	if requested > 0 && model.Bindings != nil {
		candidates := make([]string, 0, len(model.Channels))
		for _, id := range model.Channels {
			limit := model.Bindings[id].MaxOutputTokens
			if s.channels[id].config.Enabled && (limit == 0 || requested <= limit) {
				candidates = append(candidates, id)
			}
		}
		if len(candidates) == 0 {
			writeError(w, 400, "unsupported_capability", "output token limit exceeds candidate capacity")
			return nil
		}
		model.Channels = candidates
	}
	if input.Stream && !model.Stream {
		writeError(w, 400, "unsupported_capability", "streaming is not enabled for this model")
		return nil
	}
	if protocol == "anthropic_messages" {
		version := r.Header.Get("anthropic-version")
		if len(r.Header.Values("anthropic-version")) > 1 || len(r.Header.Values("anthropic-beta")) > 0 {
			writeError(w, 400, "unsupported_capability", "unsupported Messages version or beta")
			return nil
		}
		var candidates []string
		for _, id := range model.Channels {
			ch := s.channels[id].config
			if ch.Enabled && (version == "" && ch.Options.Default != "" || slices.Contains(ch.Options.Versions, version)) {
				candidates = append(candidates, id)
			}
		}
		if len(candidates) == 0 {
			writeError(w, 400, "unsupported_capability", "no enabled candidate supports the requested Messages version")
			return nil
		}
		model.Channels = candidates
		if err := validateMessages(fields, model); err != nil {
			writeError(w, 400, "unsupported_capability", err.Error())
			return nil
		}
		return &generationRequest{Version: version, Fields: fields, Alias: input.Model, Protocol: protocol, Run: run, Stream: input.Stream, Model: model}
	}
	chat := protocol == "chat_completions"
	if !chat {
		for _, k := range []string{"previous_response_id", "conversation"} {
			v := fields[k]
			if len(v) > 0 && !bytes.Equal(v, []byte("null")) && !bytes.Equal(v, []byte(`""`)) {
				writeError(w, 400, "unsupported_capability", "remote response state is unsupported")
				return nil
			}
		}
		if v := fields["store"]; v != nil && string(v) != "false" {
			writeError(w, 400, "unsupported_capability", "responses require store=false")
			return nil
		}
		fields["store"] = json.RawMessage("false")
	}
	if !supportedFormat(fields["response_format"], model.StructuredOutput) {
		writeError(w, 400, "unsupported_capability", "structured output is not verified for this model")
		return nil
	}
	var textFields map[string]json.RawMessage
	if raw, ok := fields["text"]; ok {
		if json.Unmarshal(raw, &textFields) != nil {
			writeError(w, 400, "invalid_request", "text must be an object")
			return nil
		}
		if !supportedFormat(textFields["format"], model.StructuredOutput) {
			writeError(w, 400, "unsupported_capability", "structured output is not verified for this model")
			return nil
		}
	}
	if raw, ok := fields["background"]; ok && string(raw) != "false" {
		writeError(w, 400, "unsupported_capability", "background tasks are unsupported")
		return nil
	}
	if chat && fields["n"] != nil && string(fields["n"]) != "1" {
		writeError(w, 400, "unsupported_capability", "only one choice is supported")
		return nil
	}
	if choice, ok := fields["tool_choice"]; ok {
		var mode string
		allowed := json.Unmarshal(choice, &mode) == nil && (mode == "none" || model.Tools && (mode == "auto" || mode == "required"))
		var named object
		if json.Unmarshal(choice, &named) == nil && model.Tools && (rawString(named["type"]) == "function" || protocol == "codex" && rawString(named["type"]) == "custom") {
			allowed = true
		}
		if !allowed {
			writeError(w, 400, "unsupported_capability", "unsupported tool choice")
			return nil
		}
	}
	var tools []object
	if raw, ok := fields["tools"]; ok {
		if json.Unmarshal(raw, &tools) != nil {
			writeError(w, 400, "invalid_request", "tools must be an array")
			return nil
		}
		if len(tools) > 0 && !model.Tools {
			writeError(w, 400, "unsupported_capability", "tools are not enabled for this model")
			return nil
		}
		for _, tool := range tools {
			if protocol != "codex" && !onlyKeys(tool, "type", "name", "parameters", "description", "strict", "function") || rawString(tool["type"]) != "function" && !(protocol == "codex" && rawString(tool["type"]) == "custom") {
				writeError(w, 400, "unsupported_capability", "only client-executed function/custom tools are supported")
				return nil
			}
		}
	}
	contentKey := "input"
	if chat {
		contentKey = "messages"
	}
	rawContent := fields[contentKey]
	var items []map[string]json.RawMessage
	var inputText string
	textInput := !chat && len(rawContent) > 0 && rawContent[0] == '"'
	if textInput {
		_ = json.Unmarshal(rawContent, &inputText)
	} else {
		if json.Unmarshal(rawContent, &items) != nil || len(items) == 0 {
			writeError(w, 400, "invalid_request", "expected a text input or a nonempty message array")
			return nil
		}
		for _, item := range items {
			if item == nil {
				writeError(w, 400, "invalid_request", "expected an input object")
				return nil
			}
			if chat {
				if !onlyKeys(item, "role", "name", "content", "tool_calls", "tool_call_id", "refusal") {
					writeError(w, 400, "unsupported_capability", "unsupported Chat message field")
					return nil
				}
				role := rawString(item["role"])
				switch role {
				case "user", "developer", "system", "assistant", "tool":
				case "function":
					if !model.Tools || rawString(item["name"]) == "" {
						writeError(w, 400, "invalid_request", "function result requires an enabled named tool")
						return nil
					}
				default:
					writeError(w, 400, "invalid_request", "invalid Chat role")
					return nil
				}
				hasToolCalls := false
				if role == "tool" || item["tool_call_id"] != nil {
					if !model.Tools {
						writeError(w, 400, "unsupported_capability", "tools disabled")
						return nil
					}
					if role != "tool" || rawString(item["tool_call_id"]) == "" {
						writeError(w, 400, "invalid_request", "tool result requires role tool and tool_call_id")
						return nil
					}
				}
				if calls := item["tool_calls"]; calls != nil {
					var v []object
					if json.Unmarshal(calls, &v) != nil {
						writeError(w, 400, "invalid_request", "invalid tool history")
						return nil
					}
					hasToolCalls = len(v) > 0
					if hasToolCalls && role != "assistant" {
						writeError(w, 400, "invalid_request", "tool calls require role assistant")
						return nil
					}
					for _, call := range v {
						if rawString(call["type"]) != "function" || !model.Tools {
							writeError(w, 400, "unsupported_capability", "unsupported tool history")
							return nil
						}
						var fn object
						if rawString(call["id"]) == "" || json.Unmarshal(call["function"], &fn) != nil || rawString(fn["name"]) == "" || len(fn["arguments"]) == 0 || fn["arguments"][0] != '"' {
							writeError(w, 400, "invalid_request", "tool call requires an id, function name and string arguments")
							return nil
						}
					}
				}
				content := item["content"]
				hasAssistantOutput := role == "assistant" && (hasToolCalls || rawString(item["refusal"]) != "")
				if !hasAssistantOutput && (len(content) == 0 || string(content) == "null" && role != "function") {
					writeError(w, 400, "invalid_request", "Chat message requires content")
					return nil
				}
			} else {
				kind := rawString(item["type"])
				switch kind {
				case "", "message":
					switch rawString(item["role"]) {
					case "user", "assistant", "system", "developer":
					default:
						writeError(w, 400, "invalid_request", "Responses message requires a valid role")
						return nil
					}
					if !onlyKeys(item, "role", "type", "id", "status", "content", "phase") || item["content"] == nil {
						writeError(w, 400, "unsupported_capability", "expected full inline message")
						return nil
					}
				case "reasoning":
					if !onlyKeys(item, "id", "type", "summary", "content", "encrypted_content", "status") {
						writeError(w, 400, "unsupported_capability", "unsupported reasoning item")
						return nil
					}
					if !model.Reasoning {
						writeError(w, 400, "unsupported_capability", "reasoning history disabled")
						return nil
					}
				case "item_reference":
					writeError(w, 400, "unsupported_capability", "remote items unsupported")
					return nil
				case "function_call", "function_call_output", "custom_tool_call", "custom_tool_call_output":
					if rawString(item["call_id"]) == "" || strings.HasSuffix(kind, "_output") && len(item["output"]) == 0 || kind == "function_call" && (rawString(item["name"]) == "" || item["arguments"] == nil) {
						writeError(w, 400, "invalid_request", "full inline function item and call_id required")
						return nil
					}
					if !model.Tools || (kind == "custom_tool_call" || kind == "custom_tool_call_output") && protocol != "codex" {
						writeError(w, 400, "unsupported_capability", "tools disabled")
						return nil
					}
				default:
					writeError(w, 400, "unsupported_capability", "unsupported response input item")
					return nil
				}
			}
			var content []object
			for _, key := range []string{"content", "output"} {
				raw := item[key]
				if len(raw) == 0 || raw[0] == '"' || string(raw) == "null" {
					continue
				}
				if raw[0] != '[' || json.Unmarshal(raw, &content) != nil {
					writeError(w, 400, "invalid_request", "invalid message content")
					return nil
				}
				if chat && len(content) == 0 {
					writeError(w, 400, "invalid_request", "empty Chat content array")
					return nil
				}
				for _, part := range content {
					if chat {
						kind := rawString(part["type"])
						field := "text"
						if kind == "refusal" && rawString(item["role"]) == "assistant" {
							field = "refusal"
						} else if kind != "text" {
							writeError(w, 400, "unsupported_capability", "unsupported Chat content part")
							return nil
						}
						if len(part[field]) == 0 || part[field][0] != '"' {
							writeError(w, 400, "invalid_request", "expected string in Chat content part")
							return nil
						}
						continue
					}
					switch rawString(part["type"]) {
					case "text", "input_text", "output_text", "refusal":
					case "reasoning_text":
						if rawString(item["type"]) != "reasoning" {
							writeError(w, 400, "unsupported_capability", "reasoning_text requires a reasoning item")
							return nil
						}
					default:
						writeError(w, 400, "unsupported_capability", "multimodal content is not supported")
						return nil
					}
				}
			}
		}
	}
	if protocol == "codex" {
		for _, key := range []string{"previous_response_id", "max_output_tokens", "max_tokens", "temperature", "top_p", "background", "conversation", "truncation", "service_tier"} {
			if v, ok := fields[key]; ok && !((key == "previous_response_id" || key == "conversation") && (string(v) == "null" || string(v) == `""`)) {
				writeError(w, 400, "unsupported_parameter", key+" is not supported by this Codex adapter")
				return nil
			}
		}
		if raw, ok := fields["store"]; ok && string(raw) != "false" {
			writeError(w, 400, "unsupported_parameter", "Codex requires store=false")
			return nil
		}
		fields["store"], fields["stream"] = json.RawMessage("false"), json.RawMessage("true")
		if _, ok := fields["instructions"]; !ok {
			fields["instructions"] = json.RawMessage(`"You are a helpful assistant."`)
		}
		if textInput {
			fields["input"], _ = json.Marshal([]map[string]string{{"role": "user", "content": inputText}})
		}
		// LangChain uses the route alias when selecting message roles, so it may
		// send system instead of developer even for a Codex reasoning model.
		if items != nil {
			for _, item := range items {
				if string(item["role"]) == `"system"` {
					item["role"] = json.RawMessage(`"developer"`)
				}
			}
			fields["input"], _ = json.Marshal(items)
		}
	}
	return &generationRequest{Fields: fields, Alias: input.Model, Protocol: protocol, Run: run, Stream: input.Stream, Model: model}
}
