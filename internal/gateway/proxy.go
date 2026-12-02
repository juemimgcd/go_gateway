package gateway

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strings"
	"sync"
	"time"
)

var errIdle = errors.New("upstream stream idle deadline exceeded")
var errWrite = errors.New("downstream write deadline exceeded")

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

type observedBody struct {
	io.ReadCloser
	observer *observer
	idle     time.Duration
	cancel   context.CancelCauseFunc
}

func (b *observedBody) Read(p []byte) (int, error) {
	// The timer exists only during Read, so a blocked downstream write is not
	// misclassified as an idle upstream. Cancel closes the transport's read.
	timer := time.AfterFunc(b.idle, func() { b.cancel(errIdle) })
	n, err := b.ReadCloser.Read(p)
	timer.Stop()
	if b.observer != nil {
		if n > 0 {
			b.observer.feed(p[:n])
		}
		if err == io.EOF {
			b.observer.finish()
		}
	}
	return n, err
}

type downstream struct {
	http.ResponseWriter
	timeout time.Duration
	cancel  context.CancelCauseFunc
	mu      sync.Mutex
	status  int
}

func (w *downstream) Unwrap() http.ResponseWriter { return w.ResponseWriter }
func (w *downstream) WriteHeader(status int) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.status != 0 {
		return
	}
	if err := http.NewResponseController(w.ResponseWriter).SetWriteDeadline(time.Now().Add(w.timeout)); err != nil {
		w.cancel(fmt.Errorf("set downstream deadline: %w", err))
		return
	}
	w.status = status
	w.ResponseWriter.WriteHeader(status)
}
func (w *downstream) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	controller := http.NewResponseController(w.ResponseWriter)
	if err := controller.SetWriteDeadline(time.Now().Add(w.timeout)); err != nil {
		w.cancel(err)
		return 0, err
	}
	if w.status == 0 {
		w.status = 200
	}
	n, err := w.ResponseWriter.Write(p)
	if err != nil {
		w.cancel(fmt.Errorf("%w: %w", errWrite, err))
	}
	return n, err
}
func (w *downstream) FlushError() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	controller := http.NewResponseController(w.ResponseWriter)
	if err := controller.SetWriteDeadline(time.Now().Add(w.timeout)); err != nil {
		w.cancel(err)
		return err
	}
	if w.status == 0 {
		w.status = 200
	}
	err := controller.Flush()
	if err != nil {
		w.cancel(fmt.Errorf("%w: %w", errWrite, err))
	}
	return err
}
func (w *downstream) Status() int { w.mu.Lock(); defer w.mu.Unlock(); return w.status }

func (s *Server) generate(w http.ResponseWriter, r *http.Request) {
	clientContext := r.Context()
	id := requestID()
	w.Header().Set("X-Request-ID", id)
	ctx, stopTotal := context.WithTimeout(r.Context(), s.cfg.Timeouts.Total)
	defer stopTotal()
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	start := time.Now()
	controller := http.NewResponseController(w)
	if err := controller.SetReadDeadline(start.Add(s.cfg.Timeouts.Total)); err != nil {
		writeError(w, 500, "deadline_unavailable", "cannot set request read deadline")
		return
	}
	if r.Header.Get("Content-Encoding") != "" && r.Header.Get("Content-Encoding") != "identity" {
		writeError(w, 415, "unsupported_encoding", "send uncompressed JSON")
		return
	}
	if r.URL.RawQuery != "" {
		writeError(w, 400, "invalid_request", "query parameters are not supported")
		return
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, s.cfg.Limits.RequestBytes))
	if err != nil {
		var large *http.MaxBytesError
		status := 400
		if errors.As(err, &large) {
			status = 413
		}
		writeError(w, status, "invalid_request", "cannot read request body within size and time limits")
		return
	}
	if err := controller.SetReadDeadline(time.Time{}); err != nil {
		writeError(w, 500, "deadline_unavailable", "cannot clear request read deadline")
		return
	}
	var fields map[string]json.RawMessage
	var input struct {
		Model  string `json:"model"`
		Stream bool   `json:"stream"`
	}
	if json.Unmarshal(body, &fields) != nil || json.Unmarshal(body, &input) != nil || input.Model == "" {
		writeError(w, 400, "invalid_request", "a JSON object with model is required")
		return
	}
	model, exists := s.cfg.Models[input.Model]
	if !exists {
		writeError(w, 400, "unknown_model", "model is not configured")
		return
	}
	protocol := s.channels[model.Channels[0]].config.Protocol
	chat := protocol == "chat_completions"
	if protocol == "responses" && len(model.Channels) > 1 {
		_, previous := fields["previous_response_id"]
		_, conversation := fields["conversation"]
		if previous || conversation {
			writeError(w, 400, "stateful_route_required", "state references require a route with exactly one channel")
			return
		}
	}
	if chat != (r.URL.Path == "/v1/chat/completions") {
		writeError(w, 400, "protocol_mismatch", "model does not support this endpoint")
		return
	}
	if input.Stream && !model.Stream {
		writeError(w, 400, "unsupported_capability", "streaming is not enabled for this model")
		return
	}
	for _, key := range []string{"audio", "modalities"} {
		if _, ok := fields[key]; ok {
			writeError(w, 400, "unsupported_capability", "only text and client-executed tools are supported")
			return
		}
	}
	if _, ok := fields["response_format"]; ok && !model.StructuredOutput {
		writeError(w, 400, "unsupported_capability", "structured output is not verified for this model")
		return
	}
	var textFields map[string]json.RawMessage
	if raw, ok := fields["text"]; ok {
		if json.Unmarshal(raw, &textFields) != nil {
			writeError(w, 400, "invalid_request", "text must be an object")
			return
		}
		if _, ok := textFields["format"]; ok && !model.StructuredOutput {
			writeError(w, 400, "unsupported_capability", "structured output is not verified for this model")
			return
		}
	}
	var tools []struct {
		Type string `json:"type"`
	}
	if raw, ok := fields["tools"]; ok {
		if json.Unmarshal(raw, &tools) != nil {
			writeError(w, 400, "invalid_request", "tools must be an array")
			return
		}
		if len(tools) > 0 && !model.Tools {
			writeError(w, 400, "unsupported_capability", "tools are not enabled for this model")
			return
		}
		for _, tool := range tools {
			if tool.Type != "function" && !(protocol == "codex" && tool.Type == "custom") {
				writeError(w, 400, "unsupported_capability", "only client-executed function/custom tools are supported")
				return
			}
		}
	}
	if chat {
		var messages []json.RawMessage
		if json.Unmarshal(fields["messages"], &messages) != nil || len(messages) == 0 {
			writeError(w, 400, "invalid_request", "messages must be a nonempty array")
			return
		}
	} else {
		var items []json.RawMessage
		var text string
		if json.Unmarshal(fields["input"], &items) != nil && json.Unmarshal(fields["input"], &text) != nil {
			writeError(w, 400, "invalid_request", "input must be a string or array")
			return
		}
	}
	contentKey := "input"
	if chat {
		contentKey = "messages"
	}
	var items []map[string]json.RawMessage
	if json.Unmarshal(fields[contentKey], &items) == nil {
		for _, item := range items {
			var content []struct {
				Type string `json:"type"`
			}
			if json.Unmarshal(item["content"], &content) == nil {
				for _, part := range content {
					if part.Type != "text" && part.Type != "input_text" && part.Type != "output_text" && part.Type != "refusal" {
						writeError(w, 400, "unsupported_capability", "multimodal content is not supported")
						return
					}
				}
			}
		}
	}
	if protocol == "codex" {
		for _, key := range []string{"previous_response_id", "max_output_tokens", "max_tokens", "temperature", "top_p", "background", "conversation", "truncation", "service_tier"} {
			if _, ok := fields[key]; ok {
				writeError(w, 400, "unsupported_parameter", key+" is not supported by this Codex adapter")
				return
			}
		}
		if raw, ok := fields["store"]; ok && string(raw) != "false" {
			writeError(w, 400, "unsupported_parameter", "Codex requires store=false")
			return
		}
		fields["store"], fields["stream"] = json.RawMessage("false"), json.RawMessage("true")
		if _, ok := fields["instructions"]; !ok {
			fields["instructions"] = json.RawMessage(`"You are a helpful assistant."`)
		}
		var text string
		if json.Unmarshal(fields["input"], &text) == nil {
			fields["input"], _ = json.Marshal([]map[string]string{{"role": "user", "content": text}})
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
	fields["model"], _ = json.Marshal(model.Model)
	body, err = json.Marshal(fields)
	if err != nil {
		writeError(w, 400, "invalid_request", "cannot encode request")
		return
	}
	run := r.Header.Get("X-Run-ID")
	if run != "" && !identifier.MatchString(run) {
		writeError(w, 400, "invalid_request", "invalid X-Run-ID")
		return
	}
	if !s.begin() {
		s.rateRejected.Add(1)
		w.Header().Set("Retry-After", "1")
		writeError(w, 429, "gateway_limit", "gateway is draining or rate/concurrency limit reached")
		return
	}
	defer s.wg.Done()
	record := Record{ID: id, RunID: run, Alias: input.Model, Model: model.Model, ConfigVersion: s.cfg.Version, CreatedAt: start, Outcome: "failed", Attempts: []Attempt{}}
	out := &downstream{ResponseWriter: w, timeout: s.cfg.Timeouts.Write, cancel: cancel}
	var active *channelState
	var generation uint64
	var observation *observer
	var current *Attempt
	var attemptStart time.Time
	var proxyErr error
	var cooldown time.Duration
	defer func() {
		<-s.slots
		if current != nil {
			current.DurationMS = time.Since(attemptStart).Milliseconds()
			current.ResponseStarted = current.Status != 0 && out.Status() != 0 && proxyErr == nil
			if observation != nil {
				current.Usage = observation.usage
				current.Usage.price(current.Pricing)
			}
			cause := context.Cause(ctx)
			switch {
			case errors.Is(cause, errWrite):
				current.ErrorType = "downstream_write"
				current.Outcome = "interrupted"
			case errors.Is(cause, errIdle):
				current.ErrorType = "upstream_idle"
				current.Outcome = "interrupted"
			case r.Context().Err() != nil:
				current.ErrorType = "cancelled"
				current.Outcome = "cancelled"
			case cause != nil:
				current.ErrorType = "total_timeout"
				current.Outcome = "interrupted"
			case current.Status >= 300:
				current.Outcome = "failed"
			case errors.Is(proxyErr, io.ErrUnexpectedEOF):
				current.Outcome = "interrupted"
				current.ErrorType = "interrupted"
			case proxyErr != nil:
				current.Outcome = "failed"
				if current.ErrorType == "" {
					current.ErrorType = "upstream_network"
				}
			case observation != nil && observation.outcome != "":
				current.Outcome = observation.outcome
				current.IncompleteReason = observation.reason
				if current.Outcome == "failed" {
					current.ErrorType = "upstream_response_failed"
				}
			default:
				current.Outcome = "interrupted"
				current.ErrorType = "interrupted"
			}
			record.Outcome = current.Outcome
			record.ErrorType = current.ErrorType
			if active != nil {
				active.release(generation, current.ErrorType, cooldown)
			}
		}
		record.Status = out.Status()
		var first time.Time
		if observation != nil {
			first = observation.firstOutput
		}
		s.persist(record, input.Stream, first)
	}()
	proxy := &httputil.ReverseProxy{
		FlushInterval: -1,
		Rewrite: func(p *httputil.ProxyRequest) {
			// Only explicitly supported trace/session headers reach upstream.
			p.Out.Header = make(http.Header)
			p.Out.Header.Set("Content-Type", "application/json")
			p.Out.Header.Set("Accept", "text/event-stream, application/json")
			p.Out.Header.Set("Accept-Encoding", "identity")
		},
		Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			for _, channelID := range model.Channels {
				if len(record.Attempts) >= 2 {
					break
				}
				if err := ctx.Err(); err != nil {
					return nil, err
				}
				ch := s.channels[channelID]
				epoch, ok := ch.acquire()
				if !ok {
					continue
				}
				active = ch
				generation = epoch
				key, account, err := channelCredentials(ctx, ch.config)
				if err != nil {
					switch {
					case errors.Is(ctx.Err(), context.Canceled):
						record.ErrorType = "cancelled"
						record.Outcome = "cancelled"
					case errors.Is(ctx.Err(), context.DeadlineExceeded):
						record.ErrorType = "total_timeout"
						record.Outcome = "interrupted"
					case errors.Is(err, errCredentialRejected):
						record.ErrorType = "upstream_auth"
					default:
						record.ErrorType = "credential_unavailable"
					}
					active.release(generation, record.ErrorType, 0)
					active = nil
					current = nil
					return nil, err
				}
				attemptStart = time.Now()
				record.Attempts = append(record.Attempts, Attempt{Number: len(record.Attempts) + 1, Channel: channelID, Usage: Usage{Source: "unknown"}, Pricing: model.Pricing})
				current = &record.Attempts[len(record.Attempts)-1]
				u, _ := url.Parse(ch.config.BaseURL)
				suffix := "/responses"
				if chat {
					suffix = "/chat/completions"
				}
				if protocol == "codex" {
					suffix = "/codex/responses"
				}
				u.Path = strings.TrimRight(u.Path, "/") + suffix
				up := req.Clone(ctx)
				up.URL = u
				up.Host = u.Host
				up.Body = io.NopCloser(bytes.NewReader(body))
				up.ContentLength = int64(len(body))
				up.GetBody = nil
				up.Header.Set("Authorization", "Bearer "+key)
				if protocol == "codex" {
					up.Header.Set("chatgpt-account-id", account)
					up.Header.Set("OpenAI-Beta", "responses=experimental")
					up.Header.Set("originator", "go_gateway")
				}
				response, err := s.transport.RoundTrip(up)
				if err == nil {
					return response, nil
				}
				current.DurationMS = time.Since(attemptStart).Milliseconds()
				current.Outcome = "failed"
				current.ErrorType = "upstream_network"
				var network *net.OpError
				if errors.As(err, &network) && network.Op == "dial" && ctx.Err() == nil {
					current.ErrorType = "connect"
					active.release(generation, "connect", 0)
					active = nil
					// Only a failed dial proves no generation request was sent.
					proxyErr = err
					continue
				}
				return nil, err
			}
			if proxyErr != nil {
				return nil, proxyErr
			}
			record.ErrorType = "channel_unavailable"
			return nil, fmt.Errorf("no enabled channel has capacity and a closed circuit")
		}),
		ModifyResponse: func(resp *http.Response) error {
			proxyErr = nil
			current.Status = resp.StatusCode
			current.ProviderRequestID = resp.Header.Get("x-request-id")
			for _, header := range []string{"Set-Cookie", "Authorization", "Proxy-Authenticate"} {
				resp.Header.Del(header)
			}
			resp.Header.Set("X-Request-ID", id)
			if resp.StatusCode >= 300 {
				switch {
				case resp.StatusCode == 401 || resp.StatusCode == 403:
					current.ErrorType = "upstream_auth"
				case resp.StatusCode == 429:
					current.ErrorType = "upstream_rate_limit"
					cooldown = retryDelay(resp.Header.Get("Retry-After"))
				case resp.StatusCode >= 500:
					current.ErrorType = "upstream_server"
				default:
					current.ErrorType = "invalid_request"
				}
				b, err := io.ReadAll(io.LimitReader(resp.Body, int64(s.cfg.Limits.EventBytes)+1))
				resp.Body.Close()
				if err != nil {
					return err
				}
				if len(b) > s.cfg.Limits.EventBytes {
					return fmt.Errorf("upstream error body exceeds configured event_bytes")
				}
				resp.Body = io.NopCloser(bytes.NewReader(b))
				resp.ContentLength = int64(len(b))
				resp.Header.Del("Content-Length")
				return nil
			}
			contentType, _, _ := mime.ParseMediaType(resp.Header.Get("Content-Type"))
			upstreamStream := input.Stream || protocol == "codex"
			if upstreamStream && contentType != "text/event-stream" {
				resp.Body.Close()
				return fmt.Errorf("expected SSE from upstream, got %q", contentType)
			}
			if !upstreamStream && contentType != "application/json" {
				resp.Body.Close()
				return fmt.Errorf("expected JSON from upstream, got %q", contentType)
			}
			limit := s.cfg.Limits.EventBytes
			if !upstreamStream {
				limit = int(s.cfg.Limits.ResponseBytes)
			}
			observation = &observer{codex: protocol == "codex", chat: chat, limit: limit, usage: Usage{Source: "unknown"}}
			observed := &observedBody{ReadCloser: resp.Body, idle: s.cfg.Timeouts.Idle, cancel: cancel}
			if upstreamStream {
				events := &eventStream{source: bufio.NewReader(observed), observer: observation}
				resp.Body = struct {
					io.Reader
					io.Closer
				}{events, observed}
				// The downstream must be able to detect premature EOF even if the
				// provider supplied a Content-Length for its SSE response.
				resp.ContentLength = -1
				resp.Header.Del("Content-Length")
			} else {
				observed.observer = observation
				resp.Body = observed
			}
			if protocol == "codex" && !input.Stream {
				_, err := io.Copy(io.Discard, resp.Body)
				resp.Body.Close()
				if err != nil {
					return err
				}
				if len(observation.final) == 0 {
					return fmt.Errorf("Codex stream ended without a bounded final response")
				}
				resp.Body = io.NopCloser(bytes.NewReader(observation.final))
				resp.ContentLength = int64(len(observation.final))
				resp.Header.Set("Content-Type", "application/json")
				resp.Header.Del("Content-Length")
				resp.Header.Del("Content-Encoding")
			} else if upstreamStream {
				resp.Header.Set("X-Accel-Buffering", "no")
				resp.Header.Set("Cache-Control", "no-cache")
			}
			return nil
		},
		ErrorHandler: func(w http.ResponseWriter, r *http.Request, err error) {
			proxyErr = err
			s.log.Error("upstream_request_failed", "request_id", id, "error", err)
			if out.Status() != 0 || clientContext.Err() != nil {
				return
			}
			status := 502
			var timeout net.Error
			if (errors.As(err, &timeout) && timeout.Timeout()) || errors.Is(context.Cause(ctx), context.DeadlineExceeded) || errors.Is(context.Cause(ctx), errIdle) {
				status = 504
			}
			writeError(w, status, "upstream_unavailable", "upstream call failed; use X-Request-ID to inspect logs")
		},
	}
	proxy.ServeHTTP(out, r.WithContext(ctx))
}
