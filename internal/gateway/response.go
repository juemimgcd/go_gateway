package gateway

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"mime"
	"net/http"
	"strings"
)

func (c *generationCall) prepareResponse(resp *http.Response, cancel context.CancelCauseFunc) error {
	a := c.attempt()
	a.ProviderRequestID = resp.Header.Get("X-Request-ID")
	if a.ProviderRequestID == "" {
		a.ProviderRequestID = resp.Header.Get("Request-Id")
	}
	if !runIDPattern.MatchString(a.ProviderRequestID) {
		a.ProviderRequestID = ""
	}
	encodings := resp.Header.Values("Content-Encoding")
	c.retryAfter = resp.Header.Get("Retry-After")
	contentType, _, _ := mime.ParseMediaType(resp.Header.Get("Content-Type"))
	resp.Header = make(http.Header)
	resp.Header.Set("X-Request-ID", c.record.ID)
	// Discard provider error payloads and headers which may echo prompt or credential data.
	if resp.StatusCode >= 300 {
		switch {
		case resp.StatusCode == 403:
			a.ErrorType = "upstream_permission_denied"
		case resp.StatusCode == 401:
			a.ErrorType = "upstream_auth"
			return errors.New("upstream rejected credentials")
		case resp.StatusCode == 429:
			a.ErrorType = "upstream_rate_limit"
			delay, valid := c.server.cfg.Breaker.retryDelay(c.retryAfter)
			c.cooldown = delay
			if valid {
				resp.Header.Set("Retry-After", fmt.Sprint(int(math.Ceil(delay.Seconds()))))
			}

		case resp.StatusCode >= 500:
			a.ErrorType = "upstream_server"
		case resp.StatusCode >= 400:
			a.ErrorType = "invalid_request"
		default:
			a.ErrorType = "upstream_protocol"
			return errors.New("unexpected upstream redirect")
		}
		resp.Body.Close()
		body := []byte(`{"error":{"type":"` + a.ErrorType + `","message":"upstream rejected request"}}`)
		if c.input.Protocol == "anthropic_messages" {
			body, _ = json.Marshal(messagesError(resp.StatusCode, a.ErrorType, "upstream rejected request"))
		}
		resp.Body = io.NopCloser(bytes.NewReader(body))
		resp.ContentLength = int64(len(body))
		resp.Header.Set("Content-Type", "application/json")
		c.relaying = true
		return nil
	}
	if len(encodings) > 1 || len(encodings) == 1 && !strings.EqualFold(encodings[0], "identity") {
		a.ErrorType = "upstream_protocol"
		return errors.New("unexpected upstream content encoding")
	}
	s := c.server
	stream := c.input.Stream || c.input.Protocol == "codex"
	if stream && contentType != "text/event-stream" || !stream && contentType != "application/json" {
		a.ErrorType = "upstream_protocol"
		return fmt.Errorf("unexpected upstream content type %q", contentType)
	}
	resp.Header.Set("Content-Type", contentType)
	observed := &observedBody{ReadCloser: resp.Body, idle: s.cfg.Timeouts.Idle, cancel: cancel}
	o := &c.obs
	o.codex = c.input.Protocol == "codex"
	o.messages = c.input.Protocol == "anthropic_messages"
	o.chat = c.input.Protocol == "chat_completions"
	o.limit = s.cfg.Limits.EventBytes
	o.toolBytesLeft = s.cfg.Limits.ObserverBytes
	if o.toolBytesLeft == 0 {
		o.toolBytesLeft = o.limit // Legacy configurations only have an event limit.
	}
	o.usage = Usage{Source: "unknown"}
	if stream {
		events := &eventStream{source: bufio.NewReader(observed), observer: o}
		if o.codex {
			events.totalLimit = s.cfg.Limits.SSEBytes
			events.terminalLimit = s.cfg.Limits.CodexTerminalBytes
			if s.cfg.SchemaVersion != 2 {
				events.terminalLimit = int(s.cfg.Limits.ResponseBytes)
			}
		}
		if c.input.Stream {
			resp.Body = struct {
				io.Reader
				io.Closer
			}{events, observed}
			if !o.codex && s.cfg.Limits.ObserverBytes > 0 {
				resp.Body = struct {
					io.Reader
					io.Closer
				}{&nativeStream{source: events.source, obs: o, eventLimit: s.cfg.Limits.EventBytes, observeLimit: s.cfg.Limits.ObserverBytes, remaining: s.cfg.Limits.SSEBytes}, observed}
			}
			resp.ContentLength = -1
			resp.Header.Set("X-Accel-Buffering", "no")
			resp.Header.Set("Cache-Control", "no-cache")
			c.relaying = true
			return nil
		}
		if _, err := io.Copy(io.Discard, events); err != nil {
			return err
		}
		if int64(len(o.final)) > s.cfg.Limits.ResponseBytes {
			a.ErrorType = "response_too_large"
			return errors.New("aggregated JSON response exceeds response_bytes")
		}
		if len(o.final) == 0 {
			a.ErrorType = "upstream_protocol"
			return errors.New("missing Codex terminal response")
		}
	} else {
		body, err := io.ReadAll(io.LimitReader(observed, s.cfg.Limits.ResponseBytes+1))
		if err != nil {
			return err
		}
		if int64(len(body)) > s.cfg.Limits.ResponseBytes {
			a.ErrorType = "response_too_large"
			return errors.New("response exceeds response_bytes")
		}
		if s.cfg.Limits.ObserverBytes > 0 && len(body) > s.cfg.Limits.ObserverBytes {
			if json.Valid(body) {
				o.outcome = "unknown"
			}
		} else {
			o.finish(body)
		}
		if o.outcome == "" {
			a.ErrorType = "upstream_protocol"
			return errors.New("invalid JSON response or terminal state")
		}
		o.final = body
	}
	observed.Close()
	resp.Body = io.NopCloser(bytes.NewReader(o.final))
	resp.ContentLength = int64(len(o.final))
	resp.Header.Set("Content-Type", "application/json")
	c.relaying = true
	return nil
}
