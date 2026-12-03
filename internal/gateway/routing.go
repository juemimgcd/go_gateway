package gateway

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptrace"
	"net/url"
	"strings"
	"sync/atomic"
	"time"
)

type generationCall struct {
	server            *Server
	input             *generationRequest
	record            Record
	active            *channelState
	credential        [32]byte
	credentialExpires time.Time
	epoch             uint64
	started           time.Time
	retryAfter        string
	cooldown          time.Duration
	obs               observer
	relaying          bool
}

func (c *generationCall) attempt() *Attempt { return &c.record.Attempts[len(c.record.Attempts)-1] }

func isTimeout(err error) bool {
	var ne net.Error
	return errors.As(err, &ne) && ne.Timeout()
}

// Connection acquisition includes TLS. Once any connection has been handed
// to this request, later transport errors cannot prove it was never sent.
type connectionEvidence struct {
	requested, acquired atomic.Bool
}

func (e *connectionEvidence) trace() *httptrace.ClientTrace {
	return &httptrace.ClientTrace{
		GetConn: func(string) { e.requested.Store(true) },
		GotConn: func(httptrace.GotConnInfo) { e.acquired.Store(true) },
	}
}

func (e *connectionEvidence) notSent(err error) bool {
	var network *net.OpError
	var certificate *tls.CertificateVerificationError
	return !e.acquired.Load() && (e.requested.Load() || errors.As(err, &certificate) ||
		errors.As(err, &network) && network.Op == "dial")
}

func (c *generationCall) roundTrip(req *http.Request) (*http.Response, error) {
	var dialErr error
	capacity := false
	ctx := req.Context()
	for _, id := range c.input.Model.Channels {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		limit := c.server.cfg.Retry.MaxAttempts
		if limit == 0 {
			limit = 2
		}
		if len(c.record.Attempts) == limit {
			break
		}
		ch := c.server.channels[id]
		epoch, reason := ch.acquire()
		if reason != "" {
			capacity = capacity || reason == "channel_capacity"
			continue
		}
		cred, err := loadChannelCredentials(ctx, ch.config)
		if err != nil || ctx.Err() != nil {
			ch.release(epoch, "credential_unavailable", 0)
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			c.server.log.Warn("channel_credential_failed", "channel", id, "request_id", c.record.ID, "error", err)
			continue
		}
		if ch.config.Protocol == "codex" {
			c.credential = sha256.Sum256([]byte(cred.Access))
			c.credentialExpires = cred.Expires
			if ch.rejectedCredential(c.credential) {
				ch.release(epoch, "credential_unavailable", 0)
				continue
			}
		}
		u, _ := url.Parse(ch.config.BaseURL)
		suffix := "/responses"
		switch c.input.Protocol {
		case "codex":
			suffix = "/codex/responses"
		case "anthropic_messages":
			suffix = "/v1/messages"
		case "chat_completions":
			suffix = "/chat/completions"
		}
		u.Path = strings.TrimRight(u.Path, "/") + suffix
		up := req.Clone(ctx)
		up.URL = u
		up.Host = u.Host
		model, price := c.input.Model.Model, c.input.Model.Pricing
		if binding, ok := c.input.Model.Bindings[id]; ok {
			model, price = binding.Model, binding.pricing
		}
		c.input.Fields["model"], _ = json.Marshal(model)
		body, err := json.Marshal(c.input.Fields)
		if err != nil {
			ch.release(epoch, "invalid_request", 0)
			return nil, err
		}
		up.Body = io.NopCloser(bytes.NewReader(body))
		up.ContentLength = int64(len(body))
		c.record.Model = model
		up.GetBody = nil
		up.Trailer = nil
		up.TransferEncoding = nil
		if c.input.Protocol == "anthropic_messages" {
			version := c.input.Version
			if version == "" {
				version = ch.config.Options.Default
			}
			up.Header.Set("x-api-key", cred.Access)
			up.Header.Set("anthropic-version", version)
		} else {
			up.Header.Set("Authorization", "Bearer "+cred.Access)
		}
		if c.input.Protocol == "codex" {
			up.Header.Set("chatgpt-account-id", cred.AccountID)
			up.Header.Set("OpenAI-Beta", "responses=experimental")
			up.Header.Set("originator", "go_gateway")
		}
		c.active = ch
		c.epoch = epoch
		c.started = time.Now()
		c.record.Attempts = append(c.record.Attempts, Attempt{Number: len(c.record.Attempts) + 1, Channel: id, Provider: ch.config.Provider, Protocol: c.record.Protocol, Model: model, StartedAt: c.started, Execution: "possibly_sent", Outcome: "failed", Pricing: price, Usage: Usage{Source: "unknown"}})
		// Transport can time out in TLS before it has written the request.
		var wrote atomic.Bool
		var connection connectionEvidence
		trace := connection.trace()
		trace.WroteRequest = func(info httptrace.WroteRequestInfo) { wrote.Store(info.Err == nil) }
		up = up.WithContext(httptrace.WithClientTrace(up.Context(), trace))
		resp, err := c.server.transport.RoundTrip(up)
		a := c.attempt()
		if err == nil {
			a.Execution = "response_received"
			a.Status = resp.StatusCode
			// Transport fills trailers on the original response at EOF. Keep them private.
			outgoing := *resp
			outgoing.Trailer = nil
			return &outgoing, nil
		}
		if !connection.notSent(err) {
			a.ErrorType = "upstream_network"
			if isTimeout(err) {
				a.ErrorType = "upstream_connect_or_write_timeout"
				if wrote.Load() {
					a.ErrorType = "response_headers_timeout"
				}
			}
			return nil, err
		}
		a.DurationMS = time.Since(c.started).Milliseconds()
		a.ErrorType = "connect"
		a.Execution = "not_sent"
		a.EndedAt = time.Now()
		a.Usage.Source = "not_billable"
		a.Usage.CostStatus = "not_billable"
		if a.Pricing.Basis == "api" || a.Pricing.Basis == "token" {
			zero := "0.000000000"
			a.Usage.Cost = &zero
		}
		if ctx.Err() != nil {
			ch.release(epoch, "cancelled", 0)
			c.active = nil
			return nil, ctx.Err()
		}
		ch.release(epoch, a.ErrorType, 0)
		c.active = nil
		dialErr = err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if dialErr != nil {
		c.record.ErrorType = "connect"
		return nil, dialErr
	}
	c.record.ErrorType = "channel_unavailable"
	if capacity {
		c.record.ErrorType = "channel_capacity"
	}
	return nil, fmt.Errorf("route selection: %s", c.record.ErrorType)
}

func (c *generationCall) finish(ctx context.Context, out *downstream, client context.Context) {
	kind, outcome := "", ""
	writeCause := out.timeoutCause()
	switch cause := context.Cause(ctx); {
	case errors.Is(cause, ErrShutdown):
		kind, outcome = "gateway_shutdown", "cancelled"
	case writeCause == context.DeadlineExceeded:
		kind, outcome = "total_timeout", "interrupted"
	case writeCause == errWrite:
		kind, outcome = "downstream_write", "interrupted"
	case errors.Is(cause, errIdle):
		kind, outcome = "upstream_idle", "interrupted"
	case client.Err() != nil:
		kind, outcome = "cancelled", "cancelled"
	case errors.Is(cause, errWrite):
		kind, outcome = "downstream_write", "interrupted"
	case cause != nil:
		kind, outcome = "total_timeout", "interrupted"
	}
	if c.active != nil {
		a := c.attempt()
		providerKind, providerOutcome := a.ErrorType, "failed"
		if providerKind == "" {
			providerOutcome = c.obs.outcome
			switch providerOutcome {
			case "":
				providerOutcome, providerKind = "interrupted", "interrupted"
			case "failed":
				switch c.obs.providerErrorCode {
				case "":
					providerKind = "upstream_response_failed"
				case "server_error":
					providerKind = "upstream_server"
				case "rate_limit_exceeded", "rate_limit_error":
					providerKind = "upstream_rate_limit"
					c.cooldown, _ = c.active.policy.retryDelay(c.retryAfter)
				default:
					providerKind = "invalid_request"
				}
			case "cancelled":
				providerKind = "provider_cancelled"
			}
		}
		if c.obs.err != nil {
			providerOutcome, providerKind = "interrupted", "upstream_protocol"
			if errors.Is(c.obs.err, errEventSize) {
				providerKind = "event_too_large"
			}
			if errors.Is(c.obs.err, errStreamSize) {
				providerKind = "response_too_large"
			}
		}
		if kind == "" {
			kind, outcome = providerKind, providerOutcome
		}
		// A received status or a parsed provider error remains evidence even
		// when the client disconnects before the error can be delivered.
		breakerKind := kind
		// A fully buffered, valid JSON reply proves transport recovery even when
		// the observation budget leaves its generation outcome unknown.
		if breakerKind == "" && providerOutcome == "unknown" && c.obs.final == nil {
			breakerKind = "unknown"
		}
		if a.Status != 0 && (a.ErrorType != "" || c.obs.err != nil || c.obs.outcome == "failed" || c.obs.outcome == "cancelled") {
			a.UpstreamErrorType = providerKind
			breakerKind = providerKind
		}
		a.ErrorType = kind
		a.ProviderErrorCode = c.obs.providerErrorCode
		a.Outcome = outcome
		a.IncompleteReason = c.obs.reason
		a.DurationMS = time.Since(c.started).Milliseconds()
		a.TerminalReceived = c.obs.outcome != "" && c.obs.outcome != "unknown"
		a.ResponseStarted = c.relaying && out.Status() != 0
		if c.obs.usage.Source != "" {
			a.Usage = c.obs.usage
		}
		a.ReportedModel = c.obs.reportedModel
		a.EndedAt = time.Now()
		tier := c.obs.tier
		if c.obs.messages && tier == "standard" && a.Pricing.Applies.Tiers == nil {
			tier = "default"
		}
		a.Usage.calculate(a.Pricing, a.Model, a.ReportedModel, tier)
		if !c.obs.firstOutput.IsZero() {
			a.FirstOutputMS = c.obs.firstOutput.Sub(c.started).Milliseconds()
		}
		if breakerKind == "upstream_auth" && c.active.config.Protocol == "codex" {
			c.active.rejectCredential(c.credential, c.credentialExpires)
			breakerKind = "credential_unavailable"
		}
		c.active.release(c.epoch, breakerKind, c.cooldown)
	}
	switch {
	case c.active == nil:
		c.record.Transport = "no_response"
	case outcome == "interrupted" || (outcome == "cancelled" && kind != "provider_cancelled"):
		c.record.Transport = outcome
	case c.attempt().Execution == "response_received" && c.relaying:
		c.record.Transport = "received"
	default:
		c.record.Transport = "failed"
	}
	if outcome != "" {
		c.record.Outcome = outcome
		c.record.ErrorType = kind
	}
}
