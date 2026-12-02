package gateway

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
)

type channelState struct {
	config     Channel
	slots      chan struct{}
	mu         sync.Mutex
	failures   int
	until      time.Time
	generation uint64
	probe      bool
	disabled   bool
}

// The generation identifies the circuit state that admitted a request.
func (c *channelState) acquire() (uint64, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.disabled || !c.config.Enabled || time.Now().Before(c.until) || c.probe {
		return 0, false
	}
	select {
	case c.slots <- struct{}{}:
		c.probe = !c.until.IsZero()
		return c.generation, true
	default:
		return 0, false
	}
}

func (c *channelState) release(generation uint64, kind string, retryAfter time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	<-c.slots
	if kind == "upstream_auth" {
		c.disabled = true
		return
	}
	if kind == "upstream_rate_limit" {
		until := time.Now().Add(retryAfter)
		if until.After(c.until) {
			c.until = until
			c.generation++
			c.probe = false
		}
		return
	}
	if generation != c.generation {
		return
	}
	probe := c.probe
	c.probe = false
	switch kind {
	case "connect", "upstream_network", "upstream_server", "upstream_response_failed", "upstream_idle", "interrupted":
		c.failures++
		if c.failures >= 3 || probe {
			c.until = time.Now().Add(30 * time.Second)
			c.generation++
		}
	case "", "invalid_request":
		c.failures = 0
		c.until = time.Time{}
		if probe {
			c.generation++
		}
	}
}

type Server struct {
	cfg             *Config
	store           *Store
	log             *slog.Logger
	keys            []string
	readKey         string
	channels        map[string]*channelState
	transport       *http.Transport
	slots           chan struct{}
	rateMu          sync.Mutex
	window          time.Time
	used            int
	closing         atomic.Bool
	degraded        atomic.Bool
	persistFailures atomic.Uint64
	rateRejected    atomic.Uint64
	metricsMu       sync.Mutex
	metrics         map[string]*metric
	requests        map[string]uint64
	wg              sync.WaitGroup
}

type metric struct {
	calls, completed, streams, streamCompleted, unknown uint64
	duration, firstOutput                               float64
	firstOutputCount                                    uint64
}

func NewServer(c *Config, store *Store, log *slog.Logger) (*Server, error) {
	key, readKey := os.Getenv("GATEWAY_API_KEY"), os.Getenv("GATEWAY_READ_KEY")
	if key == "" || readKey == "" || key == readKey {
		return nil, fmt.Errorf("set distinct GATEWAY_API_KEY and GATEWAY_READ_KEY")
	}
	s := &Server{cfg: c, store: store, log: log, keys: []string{key}, readKey: readKey, channels: map[string]*channelState{}, slots: make(chan struct{}, c.Limits.MaxInflight), metrics: map[string]*metric{}, requests: map[string]uint64{}}
	if old := os.Getenv("GATEWAY_PREVIOUS_API_KEY"); old != "" {
		if old == readKey {
			return nil, fmt.Errorf("previous API key must differ from read key")
		}
		s.keys = append(s.keys, old)
	}
	for _, ch := range c.Channels {
		s.channels[ch.ID] = &channelState{config: ch, slots: make(chan struct{}, ch.MaxInflight)}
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
		s.degraded.Store(true)
		log.Warn("usage_store_unavailable_at_startup", "error", err)
	}
	return s, nil
}

func (s *Server) ready() bool {
	if s.closing.Load() {
		return false
	}
	for _, ch := range s.channels {
		ch.mu.Lock()
		available := ch.config.Enabled && !ch.disabled && !time.Now().Before(ch.until)
		ch.mu.Unlock()
		if !available {
			continue
		}
		if ch.config.Protocol == "codex" {
			// An expired access token is refreshable; availability is checked again
			// under the credential lock when a generation request starts.
			if _, err := readCredentials(ch.config.CredentialFile); err != nil {
				continue
			}
		} else if os.Getenv(ch.config.APIKeyEnv) == "" {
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
		writeJSON(w, status, map[string]any{"accepting_requests": ready, "statistics_degraded": s.degraded.Load(), "config_version": s.cfg.Version})
	})))
	mux.Handle("GET /v1/models", s.auth(false, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		models := []map[string]any{}
		for alias, model := range s.cfg.Models {
			models = append(models, map[string]any{"id": alias, "object": "model", "owned_by": "gateway", "capabilities": map[string]bool{"stream": model.Stream, "tools": model.Tools, "structured_output": model.StructuredOutput}})
		}
		writeJSON(w, 200, map[string]any{"object": "list", "data": models})
	})))
	for _, path := range []string{"/v1/responses", "/v1/chat/completions"} {
		mux.Handle("POST "+path, s.auth(false, http.HandlerFunc(s.generate)))
	}
	mux.Handle("GET /metrics", s.auth(true, http.HandlerFunc(s.prometheus)))
	mux.Handle("GET /internal/requests/{id}", s.auth(true, http.HandlerFunc(s.requestDetail)))
	mux.Handle("GET /internal/usage", s.auth(true, http.HandlerFunc(s.summary)))
	mux.Handle("GET /internal/runs/{run}/usage", s.auth(true, http.HandlerFunc(s.summary)))
	return mux
}

func (s *Server) auth(read bool, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		keys := s.keys
		if read {
			keys = []string{s.readKey}
		}
		valid := 0
		for _, key := range keys {
			valid |= subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), []byte("Bearer "+key))
		}
		if valid != 1 {
			w.Header().Set("WWW-Authenticate", "Bearer")
			writeError(w, 401, "unauthorized", "invalid service key")
			return
		}
		next.ServeHTTP(w, r)
	})
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}
func writeError(w http.ResponseWriter, status int, kind, message string) {
	writeJSON(w, status, map[string]any{"error": map[string]string{"type": kind, "message": message}})
}

func requestID() string { var b [16]byte; _, _ = rand.Read(b[:]); return hex.EncodeToString(b[:]) }

func (s *Server) begin() bool {
	s.rateMu.Lock()
	defer s.rateMu.Unlock()
	if s.closing.Load() {
		return false
	}
	if time.Since(s.window) >= time.Minute {
		s.window = time.Now()
		s.used = 0
	}
	if s.used >= s.cfg.Limits.RequestsPerMinute {
		return false
	}
	select {
	case s.slots <- struct{}{}:
		s.used++
		s.wg.Add(1)
		return true
	default:
		return false
	}
}

func (s *Server) Drain() { s.rateMu.Lock(); s.closing.Store(true); s.rateMu.Unlock() }
func (s *Server) Wait()  { s.wg.Wait(); s.transport.CloseIdleConnections() }

func (s *Server) persist(r Record, stream bool, firstOutput time.Time) {
	r.DurationMS = time.Since(r.CreatedAt).Milliseconds()
	s.metricsMu.Lock()
	s.requests[fmt.Sprintf("model=%q,outcome=%q", r.Alias, r.Outcome)]++
	s.metricsMu.Unlock()
	for _, a := range r.Attempts {
		s.metricsMu.Lock()
		key := fmt.Sprintf("model=%q,channel=%q", r.Alias, a.Channel)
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
		if stream {
			m.streams++
			if a.Outcome == "completed" {
				m.streamCompleted++
			}
		}
		if a.Usage.Source == "unknown" {
			m.unknown++
		}
		if !firstOutput.IsZero() {
			m.firstOutput += firstOutput.Sub(r.CreatedAt).Seconds()
			m.firstOutputCount++
		}
		s.metricsMu.Unlock()
	}
	s.log.Info("request_finished", "request_id", r.ID, "run_id", r.RunID, "model", r.Alias, "outcome", r.Outcome, "http_status", r.Status, "duration_ms", r.DurationMS, "attempts", len(r.Attempts))
	ctx, cancel := context.WithTimeout(context.Background(), s.cfg.Timeouts.Persist)
	defer cancel()
	if err := s.store.Save(ctx, r); err != nil {
		s.degraded.Store(true)
		s.persistFailures.Add(1)
		s.log.Error("usage_persist_failed", "error", err, "record", r)
	} else {
		s.degraded.Store(false)
	}
}

func (s *Server) requestDetail(w http.ResponseWriter, r *http.Request) {
	if !identifier.MatchString(r.PathValue("id")) {
		writeError(w, 400, "invalid_request", "invalid request ID")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), s.cfg.Timeouts.Persist)
	defer cancel()
	data, err := s.store.Request(ctx, r.PathValue("id"))
	if errors.Is(err, pgx.ErrNoRows) {
		writeError(w, 404, "not_found", "request not found")
		return
	}
	if err != nil {
		s.log.Error("usage_query_failed", "error", err)
		writeError(w, 503, "database_unavailable", "usage store unavailable")
		return
	}
	writeJSON(w, 200, data)
}

func (s *Server) summary(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	from, to := time.Now().Add(-24*time.Hour), time.Now()
	var err error
	if q.Get("from") != "" {
		from, err = time.Parse(time.RFC3339, q.Get("from"))
		if err != nil {
			writeError(w, 400, "invalid_request", "from must be RFC3339")
			return
		}
	}
	if q.Get("to") != "" {
		to, err = time.Parse(time.RFC3339, q.Get("to"))
		if err != nil {
			writeError(w, 400, "invalid_request", "to must be RFC3339")
			return
		}
	}
	if !to.After(from) || to.Sub(from) > 366*24*time.Hour {
		writeError(w, 400, "invalid_request", "time range must be positive and at most 366 days")
		return
	}
	run := r.PathValue("run")
	for _, value := range []string{q.Get("model"), q.Get("channel"), run} {
		if value != "" && !identifier.MatchString(value) {
			writeError(w, 400, "invalid_request", "invalid filter")
			return
		}
	}
	ctx, cancel := context.WithTimeout(r.Context(), s.cfg.Timeouts.Persist)
	defer cancel()
	data, err := s.store.Summarize(ctx, from, to, q.Get("model"), q.Get("channel"), run)
	if err != nil {
		s.log.Error("usage_query_failed", "error", err)
		writeError(w, 503, "database_unavailable", "usage store unavailable")
		return
	}
	count, err := s.store.CountRequests(ctx, from, to, q.Get("model"), q.Get("channel"), run)
	if err != nil {
		s.log.Error("usage_query_failed", "error", err)
		writeError(w, 503, "database_unavailable", "usage store unavailable")
		return
	}
	writeJSON(w, 200, map[string]any{"from": from, "to": to, "requests": count, "saved_records_only": true, "statistics_degraded": s.degraded.Load(), "currencies": data})
}

func (s *Server) prometheus(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	var memory runtime.MemStats
	runtime.ReadMemStats(&memory)
	fmt.Fprintf(w, "gateway_heap_bytes %d\ngateway_goroutines %d\n", memory.HeapAlloc, runtime.NumGoroutine())
	fmt.Fprintf(w, "gateway_inflight %d\ngateway_rate_rejected_total %d\ngateway_usage_persist_failed_total %d\n", len(s.slots), s.rateRejected.Load(), s.persistFailures.Load())
	if s.degraded.Load() {
		fmt.Fprintln(w, "gateway_statistics_degraded 1")
	} else {
		fmt.Fprintln(w, "gateway_statistics_degraded 0")
	}
	s.metricsMu.Lock()
	defer s.metricsMu.Unlock()
	for labels, count := range s.requests {
		fmt.Fprintf(w, "gateway_requests_total{%s} %d\n", labels, count)
	}
	for labels, m := range s.metrics {
		for name, value := range map[string]uint64{"attempts_total": m.calls, "completed_total": m.completed, "streams_total": m.streams, "streams_completed_total": m.streamCompleted, "unknown_usage_total": m.unknown, "first_output_seconds_count": m.firstOutputCount} {
			fmt.Fprintf(w, "gateway_%s{%s} %d\n", name, labels, value)
		}
		fmt.Fprintf(w, "gateway_duration_seconds_sum{%s} %g\ngateway_duration_seconds_count{%s} %d\ngateway_first_output_seconds_sum{%s} %g\n", labels, m.duration, labels, m.calls, labels, m.firstOutput)
	}
	for id, ch := range s.channels {
		ch.mu.Lock()
		open := ch.disabled || time.Now().Before(ch.until)
		ch.mu.Unlock()
		value := 0
		if open {
			value = 1
		}
		fmt.Fprintf(w, "gateway_channel_unavailable{channel=%q} %d\ngateway_channel_inflight{channel=%q} %d\n", id, value, id, len(ch.slots))
	}
}

func retryDelay(value string) time.Duration {
	if seconds, err := strconv.Atoi(strings.TrimSpace(value)); err == nil && seconds >= 0 {
		return time.Duration(min(seconds, 3600)) * time.Second
	}
	if date, err := http.ParseTime(value); err == nil {
		return min(max(time.Until(date), time.Second), time.Hour)
	}
	return time.Minute
}
