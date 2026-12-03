package gateway

import (
	"context"
	"crypto/rand"

	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math"
	"net"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

type Server struct {
	cfg             *Config
	store           usageStore
	handlers        chan struct{}
	readers         chan struct{}
	routed          map[string]bool
	log             *slog.Logger
	identities      []principal
	readDigest      [32]byte
	appStates       map[string]*appState
	channels        map[string]*channelState
	transport       *http.Transport
	slots           chan struct{}
	rateMu          sync.Mutex
	window          time.Time
	used            int
	closing         atomic.Bool
	storeStatus     storeHealth
	schemaFailed    atomic.Bool
	persistFailures atomic.Uint64
	unauthorized    atomic.Uint64
	invalidRequests atomic.Uint64
	rateRejected    atomic.Uint64
	metricsMu       sync.Mutex
	metrics         map[string]*metric
	latencies       map[string]requestLatency
	attemptOutcomes map[string]uint64
	requests        map[string]uint64
	wg              sync.WaitGroup
}

// A successful operation clears only failures it can disprove.
type storeHealth struct {
	mu                          sync.Mutex
	base                        string // ok, unavailable, write_failed or schema_incompatible
	detailFailed, summaryFailed bool
}

func (h *storeHealth) Store(status string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	switch {
	case status == "ok":
		h.base, h.detailFailed, h.summaryFailed = "ok", false, false
	case status == "detail_failed":
		h.detailFailed = true
	case status == "summary_failed":
		h.summaryFailed = true
	case h.base != "schema_incompatible":
		h.base = status
	}
}

func (h *storeHealth) recovered(operation string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	switch operation {
	case "detail_failed":
		h.detailFailed = false
	case "summary_failed":
		h.summaryFailed = false
	}
	if h.base == "unavailable" || h.base == operation || (h.base == "query_failed" && operation != "write_failed") {
		h.base = "ok"
	}
}

func (h *storeHealth) Load() string {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.base == "ok" && (h.detailFailed || h.summaryFailed) {
		return "query_failed"
	}
	return h.base
}

type requestLatency struct {
	duration, firstOutput float64
	calls, outputs        uint64
}
type metric struct {
	unknownCost, notSent, transportComplete             uint64
	calls, completed, streams, streamCompleted, unknown uint64
	duration, firstOutput                               float64
	firstOutputCount                                    uint64
}

func NewServer(c *Config, store usageStore, log *slog.Logger) (*Server, error) {
	s := &Server{
		cfg: c, store: store, log: log,
		handlers: make(chan struct{}, c.Limits.MaxActiveHandlers),
		readers:  make(chan struct{}, c.Limits.MaxActiveHandlers),
		slots:    make(chan struct{}, c.Limits.MaxInflight),
		channels: map[string]*channelState{}, routed: map[string]bool{},
		latencies: map[string]requestLatency{}, metrics: map[string]*metric{}, requests: map[string]uint64{},
	}
	s.storeStatus.Store("ok")
	s.attemptOutcomes = make(map[string]uint64)
	if err := s.loadKeys(); err != nil {
		return nil, err
	}
	for _, ch := range c.Channels {
		s.channels[ch.ID] = &channelState{config: ch, policy: c.Breaker, slots: make(chan struct{}, ch.MaxInflight)}
	}
	for _, m := range c.Models {
		for _, id := range m.Channels {
			s.routed[id] = true
		}
	}
	for _, m := range c.routeIndex {
		for _, id := range m.Channels {
			s.routed[id] = true
		}
	}
	s.transport = http.DefaultTransport.(*http.Transport).Clone()
	s.transport.DialContext = (&net.Dialer{Timeout: c.Timeouts.Connect, KeepAlive: 30 * time.Second}).DialContext
	s.transport.TLSHandshakeTimeout = c.Timeouts.Connect
	s.transport.ResponseHeaderTimeout = c.Timeouts.Headers
	s.transport.DisableCompression = true
	s.transport.MaxIdleConnsPerHost = c.Limits.MaxInflight
	ctx, cancel := context.WithTimeout(context.Background(), c.Timeouts.Persist)
	defer cancel()
	if err := store.Ping(ctx); err != nil {
		s.setStoreFailure(err, "unavailable")
		if s.storeStatus.Load() == "schema_incompatible" {
			return nil, fmt.Errorf("run gateway migrate: %w", err)
		}
		log.Warn("usage_store_unavailable_at_startup", "error", err)
	}
	return s, nil
}

func (s *Server) setStoreFailure(err error, status string) {
	var pgErr *pgconn.PgError
	if errors.Is(err, pgx.ErrNoRows) || (errors.As(err, &pgErr) && (pgErr.Code == "42P01" || pgErr.Code == "42703")) {
		s.schemaFailed.Store(true)
		status = "schema_incompatible"
	}
	s.storeStatus.Store(status)
}

func (s *Server) Ready() bool { return s.ready() }
func (s *Server) ready() bool {
	if s.closing.Load() || s.schemaFailed.Load() {
		return false
	}
	for id := range s.routed {
		ch := s.channels[id]
		ch.mu.Lock()
		available := ch.config.Enabled && !ch.disabled && !time.Now().Before(ch.until) && !time.Now().Before(ch.rateUntil)
		ch.mu.Unlock()
		if !available {
			continue
		}
		if !ch.credentialAvailable() {
			continue
		}
		return true
	}
	return false
}

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) { writeJSON(w, 200, map[string]any{"status": "ok"}) })
	mux.Handle("GET /readyz", s.auth(true, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		status := 200
		ready := s.ready()
		if !ready {
			status = 503
		}
		storeStatus := s.storeStatus.Load()
		writeJSON(w, status, map[string]any{"accepting_requests": ready, "statistics_status": storeStatus, "statistics_degraded": storeStatus != "ok", "config_version": s.cfg.Version})
	})))
	mux.Handle("GET /v1/models", s.auth(false, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		models := []map[string]any{}
		aliases := map[string]bool{}
		for alias := range s.cfg.Models {
			aliases[alias] = true
		}
		for k := range s.cfg.routeIndex {
			if k.Protocol != "anthropic_messages" {
				aliases[k.Alias] = true
			}
		}
		for _, alias := range slices.Sorted(maps.Keys(aliases)) {
			if caller(r).models[alias] {
				models = append(models, map[string]any{"id": alias, "object": "model", "owned_by": "gateway", "created": 0})
			}
		}
		writeJSON(w, 200, map[string]any{"object": "list", "data": models})
	})))
	for _, path := range []string{"/v1/responses", "/v1/chat/completions", "/v1/messages"} {
		mux.Handle("POST "+path, s.auth(false, http.HandlerFunc(s.generate)))
	}
	mux.Handle("GET /metrics", s.auth(true, http.HandlerFunc(s.prometheus)))
	mux.Handle("GET /internal/requests/{id}", s.auth(true, http.HandlerFunc(s.requestDetail)))
	mux.Handle("GET /internal/usage", s.auth(true, http.HandlerFunc(s.summary)))
	mux.Handle("GET /internal/runs/{run}/usage", s.auth(true, http.HandlerFunc(s.summary)))
	mux.Handle("GET /gateway/v1/usage", s.auth(false, http.HandlerFunc(s.summary)))
	mux.Handle("GET /gateway/v1/requests/{id}", s.auth(false, http.HandlerFunc(s.requestDetail)))
	mux.Handle("GET /gateway/v1/runs/{run}/usage", s.auth(false, http.HandlerFunc(s.summary)))
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// net/http may drain unread bodies even on an early 403, 404 or 405.
		if r.Body != http.NoBody && s.cfg.Timeouts.RequestBody > 0 {
			_ = http.NewResponseController(w).SetReadDeadline(time.Now().Add(s.cfg.Timeouts.RequestBody))
		}
		w.Header().Set("X-Request-ID", requestID())
		if strings.HasPrefix(r.URL.Path, "/v1/messages") {
			w = &messagesWriter{w}
		}
		_, pattern := mux.Handler(r)
		if pattern == "" || r.Method == "HEAD" {
			for _, method := range []string{"GET", "POST"} {
				probe := *r
				probe.Method = method
				if _, p := mux.Handler(&probe); p != "" {
					w.Header().Set("Allow", method)
					writeError(w, 405, "method_not_allowed", "method not supported")
					return
				}
			}
			writeError(w, 404, "unsupported_endpoint", "endpoint not supported")
			return
		}
		mux.ServeHTTP(w, r)
	})
}
func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}
func writeError(w http.ResponseWriter, status int, kind, message string) {
	writeJSON(w, status, errorEnvelope(w, status, kind, message))
}

func requestID() string { var b [16]byte; _, _ = rand.Read(b[:]); return hex.EncodeToString(b[:]) }

func (s *Server) enter(app *appState) string {
	s.rateMu.Lock()
	defer s.rateMu.Unlock()
	if s.closing.Load() || s.schemaFailed.Load() {
		return "gateway_draining"
	}
	if len(s.handlers) == cap(s.handlers) {
		return "gateway_limit"
	}
	if len(app.handlers) == cap(app.handlers) {
		return "application_limit"
	}
	s.handlers <- struct{}{}
	app.handlers <- struct{}{}
	s.wg.Add(1)
	return ""
}
func (s *Server) reject(w http.ResponseWriter, r *http.Request, kind string, delay int) {
	c := http.NewResponseController(w)
	_ = c.SetReadDeadline(time.Now())
	_ = c.SetWriteDeadline(time.Now().Add(s.cfg.Timeouts.Write))
	w.Header().Set("Connection", "close")
	if delay > 0 {
		w.Header().Set("Retry-After", strconv.Itoa(delay))
	}
	if kind == "gateway_draining" {
		writeError(w, 503, kind, "gateway is draining")
		return
	}
	s.rateRejected.Add(1)
	writeError(w, 429, kind, "gateway capacity reached")
}
func (s *Server) begin(app *appState) (string, int) {
	s.rateMu.Lock()
	defer s.rateMu.Unlock()
	if s.closing.Load() || s.schemaFailed.Load() {
		return "gateway_draining", 0
	}
	if time.Since(s.window) >= time.Minute {
		s.window = time.Now()
		s.used = 0
		for _, a := range s.appStates {
			a.used = 0
		}
	}
	if s.used >= s.cfg.Limits.RequestsPerMinute {
		return "gateway_limit", int(math.Ceil(time.Until(s.window.Add(time.Minute)).Seconds()))
	}
	if app.used >= app.limits.RPM {
		return "application_limit", int(math.Ceil(time.Until(s.window.Add(time.Minute)).Seconds()))
	}
	if len(s.slots) == cap(s.slots) {
		return "gateway_limit", 0
	}
	if len(app.slots) == cap(app.slots) {
		return "application_limit", 0
	}
	s.slots <- struct{}{}
	app.slots <- struct{}{}
	app.used++
	s.used++
	return "", 0
}

func (s *Server) Drain() { s.rateMu.Lock(); s.closing.Store(true); s.rateMu.Unlock() }
func (s *Server) Wait()  { s.wg.Wait(); s.transport.CloseIdleConnections() }

func (s *Server) persist(r Record, stream bool, firstOutput time.Time) {
	r.EndedAt = time.Now()
	r.DurationMS = r.EndedAt.Sub(r.CreatedAt).Milliseconds()
	r.AdapterVersion = "1"
	r.AttemptCount = len(r.Attempts)
	s.metricsMu.Lock()
	s.requests[fmt.Sprintf("model=%q,outcome=%q", r.Alias, r.Outcome)]++
	latency := s.latencies[r.Alias]
	latency.calls++
	latency.duration += float64(r.DurationMS) / 1000
	if !firstOutput.IsZero() {
		latency.outputs++
		latency.firstOutput += firstOutput.Sub(r.CreatedAt).Seconds()
	}
	s.latencies[r.Alias] = latency
	s.metricsMu.Unlock()
	for _, a := range r.Attempts {
		s.metricsMu.Lock()
		key := fmt.Sprintf("model=%q,channel=%q", r.Alias, a.Channel)
		s.attemptOutcomes[fmt.Sprintf("%s,outcome=%q,error_type=%q", key, a.Outcome, a.ErrorType)]++
		m := s.metrics[key]
		if m == nil {
			m = &metric{}
			s.metrics[key] = m
		}
		m.calls++
		m.duration += float64(a.DurationMS) / 1000
		if a.Outcome == "completed" {
			m.completed++
		}
		if a.Execution == "not_sent" {
			m.notSent++
		}
		if stream {
			m.streams++
			if a.TerminalReceived && r.Transport == "received" {
				m.transportComplete++
			}
			if a.Outcome == "completed" {
				m.streamCompleted++
			}
		}
		if a.Usage.CostStatus == "unknown" {
			m.unknownCost++
		}
		if a.Usage.Source == "unknown" {
			m.unknown++
		}
		if a.Number == len(r.Attempts) && !firstOutput.IsZero() {
			m.firstOutput += float64(a.FirstOutputMS) / 1000
			m.firstOutputCount++
		}
		s.metricsMu.Unlock()
	}
	s.log.Info("request_finished", "application_id", r.Application, "key_id", r.Key, "request_id", r.ID, "run_id", r.RunID, "model", r.Alias, "outcome", r.Outcome, "error_type", r.ErrorType, "http_status", r.Status, "duration_ms", r.DurationMS, "attempts", len(r.Attempts))
	ctx, cancel := context.WithTimeout(context.Background(), s.cfg.Timeouts.Persist)
	defer cancel()
	if err := s.store.Save(ctx, r); err != nil {
		s.setStoreFailure(err, "write_failed")
		s.persistFailures.Add(1)
		// Provider-specific raw usage extensions are unnecessary for manual cost reconciliation.
		sanitized := r
		sanitized.Attempts = slices.Clone(r.Attempts)
		for i := range sanitized.Attempts {
			sanitized.Attempts[i].Usage.Raw = nil
		}
		s.log.Error("usage_persist_failed", "error", err, "record", sanitized)
	} else {
		s.storeStatus.recovered("write_failed")
	}
}

func (s *Server) requestDetail(w http.ResponseWriter, r *http.Request) {
	if !identifier.MatchString(r.PathValue("id")) {
		writeError(w, 400, "invalid_request", "invalid request ID")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), s.cfg.Timeouts.Persist)
	defer cancel()
	app := r.URL.Query().Get("application_id")
	if p := caller(r); p != nil {
		app = p.app.id
	}
	data, err := s.store.Request(ctx, r.PathValue("id"), app)
	if errors.Is(err, pgx.ErrNoRows) && r.Context().Err() == nil {
		s.storeStatus.recovered("detail_failed")
		writeError(w, 404, "not_found", "request not found")
		return
	}
	if !s.queryReady(w, r.Context(), ctx, err, "detail_failed") {
		return
	}
	if caller(r) != nil {
		var record Record
		if err := json.Unmarshal(data, &record); err != nil {
			writeError(w, 503, "database_unavailable", "invalid usage record")
			return
		}
		attempts := []map[string]any{}
		for _, a := range record.Attempts {
			var currency *string
			if a.Pricing.Currency != "" {
				currency = &a.Pricing.Currency
			}
			attempts = append(attempts, map[string]any{"attempt_no": a.Number, "outcome": a.Outcome, "usage": a.Usage, "currency": currency, "billing_basis": a.Pricing.Basis})
		}
		var run *string
		if record.RunID != "" {
			run = &record.RunID
		}
		writeJSON(w, 200, map[string]any{"request_id": record.ID, "run_id": run, "application_id": record.Application, "key_id": record.Key, "model": record.Alias, "protocol": record.Protocol, "outcome": record.Outcome, "attempts": attempts})
		return
	}
	writeJSON(w, 200, data)
}

func (s *Server) summary(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	run := r.PathValue("run")
	var from, to *time.Time
	for key, dest := range map[string]**time.Time{"from": &from, "to": &to} {
		if raw := q.Get(key); raw != "" {
			v, err := time.Parse(time.RFC3339, raw)
			if err != nil {
				writeError(w, 400, "invalid_request", key+" must be RFC3339")
				return
			}
			*dest = &v
		}
	}
	if run == "" {
		if to == nil {
			v := time.Now()
			to = &v
		}
		if from == nil {
			v := to.Add(-24 * time.Hour)
			from = &v
		}
	}
	if from != nil && to != nil && (!to.After(*from) || to.Sub(*from) > 366*24*time.Hour) {
		writeError(w, 400, "invalid_request", "range must be positive and at most 366 days")
		return
	}
	if run != "" && !runIDPattern.MatchString(run) {
		writeError(w, 400, "invalid_request", "invalid run ID")
		return
	}
	for _, value := range []string{q.Get("model"), q.Get("channel")} {
		if value != "" && !identifier.MatchString(value) {
			writeError(w, 400, "invalid_request", "invalid filter")
			return
		}
	}
	ctx, cancel := context.WithTimeout(r.Context(), s.cfg.Timeouts.Persist)
	defer cancel()
	app := q.Get("application_id")
	if p := caller(r); p != nil {
		app = p.app.id
	}
	if run != "" && app == "" {
		writeError(w, 400, "invalid_request", "run query requires application_id")
		return
	}
	data, err := s.store.Summarize(ctx, from, to, q.Get("model"), q.Get("channel"), run, app)
	if !s.queryReady(w, r.Context(), ctx, err, "summary_failed") {
		return
	}
	if run != "" && data.Requests == 0 {
		writeError(w, 404, "not_found", "run not found")
		return
	}
	writeJSON(w, 200, struct {
		Totals
		From     *time.Time `json:"from"`
		To       *time.Time `json:"to"`
		Saved    bool       `json:"saved_records_only"`
		Degraded bool       `json:"statistics_degraded"`
	}{data, from, to, true, s.storeStatus.Load() != "ok"})
}

func (s *Server) queryReady(w http.ResponseWriter, caller, query context.Context, err error, operation string) bool {
	switch {
	case caller.Err() != nil:
		return false
	case err == nil:
		s.storeStatus.recovered(operation)
		return true
	case errors.Is(query.Err(), context.DeadlineExceeded):
		s.setStoreFailure(err, operation)
		writeError(w, 504, "database_timeout", "usage query exceeded its deadline")
	default:
		s.setStoreFailure(err, operation)
		s.log.Error("usage_query_failed", "error", err)
		writeError(w, 503, "database_unavailable", "usage store unavailable")
	}
	return false
}

func (b BreakerPolicy) retryDelay(value string) (time.Duration, bool) {
	fallback, maximum := b.DefaultCooldown, b.MaxCooldown
	if maximum == 0 {
		fallback, maximum = time.Minute, time.Hour
	}
	value = strings.TrimSpace(value)
	seconds, err := strconv.ParseUint(value, 10, 64)
	if errors.Is(err, strconv.ErrRange) && strings.Trim(value, "0123456789") == "" {
		return maximum, true
	}
	if err == nil {
		if seconds > uint64(maximum/time.Second) {
			return maximum, true
		}
		return time.Duration(seconds) * time.Second, true
	}
	if date, err := http.ParseTime(value); err == nil {
		return min(max(time.Until(date), 0), maximum), true
	}
	return fallback, false
}
