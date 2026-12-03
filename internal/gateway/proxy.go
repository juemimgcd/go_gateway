package gateway

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httputil"
	"sync"
	"time"
)

var ErrShutdown = errors.New("gateway shutdown deadline reached")

var errIdle = errors.New("upstream stream idle deadline exceeded")
var errWrite = errors.New("downstream write deadline exceeded")

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

type observedBody struct {
	io.ReadCloser
	idle   time.Duration
	cancel context.CancelCauseFunc
}

func (b *observedBody) Read(p []byte) (int, error) {
	// The timer exists only during Read, so a blocked downstream write is not
	// misclassified as an idle upstream. Cancel closes the transport's read.
	expired := make(chan struct{})
	timer := time.AfterFunc(b.idle, func() { b.cancel(errIdle); close(expired) })
	n, err := b.ReadCloser.Read(p)
	if !timer.Stop() {
		<-expired
		return n, errIdle
	}
	return n, err
}

type downstream struct {
	http.ResponseWriter
	timeout           time.Duration
	cancel            context.CancelCauseFunc
	mu                sync.Mutex
	status            int
	writeTimeout      bool
	total             time.Time
	totalWriteTimeout bool
}

func (w *downstream) Unwrap() http.ResponseWriter { return w.ResponseWriter }

// Called with mu held. A blocked write consumes the remaining model budget.
func (w *downstream) writeDeadline() time.Time {
	d := time.Now().Add(w.timeout)
	if !w.total.IsZero() && w.total.Before(d) {
		return w.total
	}
	return d
}
func (w *downstream) WriteHeader(status int) {
	w.mu.Lock()
	defer w.mu.Unlock()
	// Informational upstream headers may contain private metadata. Only commit the final response.
	if status < 200 || w.status != 0 {
		return
	}
	if err := http.NewResponseController(w.ResponseWriter).SetWriteDeadline(w.writeDeadline()); err != nil {
		w.cancel(fmt.Errorf("set downstream deadline: %w", err))
		return
	}
	w.status = status
	w.ResponseWriter.WriteHeader(status)
	if err := http.NewResponseController(w.ResponseWriter).SetWriteDeadline(time.Time{}); err != nil {
		w.cancel(err)
	}
}
func (w *downstream) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	controller := http.NewResponseController(w.ResponseWriter)
	if err := controller.SetWriteDeadline(w.writeDeadline()); err != nil {
		w.cancel(err)
		return 0, err
	}
	if w.status == 0 {
		w.status = 200
	}
	n, err := w.ResponseWriter.Write(p)
	if err == nil {
		err = controller.SetWriteDeadline(time.Time{})
	}
	if err != nil {
		if isTimeout(err) {
			w.writeTimeout = true
			w.totalWriteTimeout = !w.total.IsZero() && !time.Now().Before(w.total)
		}
		w.cancel(fmt.Errorf("%w: %w", errWrite, err))
	}
	return n, err
}
func (w *downstream) FlushError() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	controller := http.NewResponseController(w.ResponseWriter)
	if err := controller.SetWriteDeadline(w.writeDeadline()); err != nil {
		w.cancel(err)
		return err
	}
	if w.status == 0 {
		w.status = 200
	}
	err := controller.Flush()
	if err == nil {
		err = controller.SetWriteDeadline(time.Time{})
	}
	if err != nil {
		if isTimeout(err) {
			w.writeTimeout = true
			w.totalWriteTimeout = !w.total.IsZero() && !time.Now().Before(w.total)
		}
		w.cancel(fmt.Errorf("%w: %w", errWrite, err))
	}
	return err
}
func (w *downstream) timeoutCause() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.totalWriteTimeout {
		return context.DeadlineExceeded
	}
	if w.writeTimeout {
		return errWrite
	}
	return nil
}
func (w *downstream) Status() int { w.mu.Lock(); defer w.mu.Unlock(); return w.status }

func (s *Server) generate(w http.ResponseWriter, r *http.Request) {
	clientContext := r.Context()
	id := w.Header().Get("X-Request-ID")
	ctx, stopTotal := context.WithTimeout(r.Context(), max(s.cfg.Timeouts.Total, s.cfg.Timeouts.MaxTotal))
	defer stopTotal()
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	start := time.Now()
	principal := caller(r)
	if kind := s.enter(principal.app); kind != "" {
		s.reject(w, r, kind, 0)
		return
	}
	defer func() { <-principal.app.handlers; <-s.handlers; s.wg.Done() }()
	deadline, _ := ctx.Deadline()
	out := &downstream{ResponseWriter: w, timeout: s.cfg.Timeouts.Write, cancel: cancel}
	readDeadline := deadline
	if s.cfg.Timeouts.RequestBody > 0 {
		readDeadline = minTime(readDeadline, start.Add(s.cfg.Timeouts.RequestBody))
	}
	input := s.prepareRequest(out, r, start, readDeadline)
	if input == nil {
		s.invalidRequests.Add(1)
		return
	}
	deadline = start.Add(input.Model.totalTimeout(s.cfg.Timeouts.Total))
	ctx, stopRoute := context.WithDeadline(ctx, deadline)
	defer stopRoute()
	if ctx.Err() != nil {
		writeError(w, 504, "upstream_timeout", "model deadline expired")
		return
	}
	if kind, delay := s.begin(principal.app); kind != "" {
		s.reject(w, r, kind, delay)
		return
	}
	call := generationCall{server: s, input: input, record: Record{Application: principal.app.id, Key: principal.key.ID, Protocol: input.Protocol, ID: id, RunID: input.Run, Alias: input.Alias, Model: input.Model.Model, ConfigVersion: s.cfg.Version, CreatedAt: start, Outcome: "failed", Attempts: []Attempt{}}}
	defer func() {
		call.finish(ctx, out, clientContext)
		<-principal.app.slots
		<-s.slots
		call.record.Status = out.Status()
		s.persist(call.record, input.Stream, call.obs.firstOutput)
	}()
	out.total = deadline
	proxy := httputil.ReverseProxy{FlushInterval: -1, Rewrite: func(p *httputil.ProxyRequest) {
		p.Out.Header = make(http.Header)
		p.Out.Header.Set("Content-Type", "application/json")
		p.Out.Header.Set("Accept", "text/event-stream, application/json")
		p.Out.Header.Set("Accept-Encoding", "identity")
	}, Transport: roundTripFunc(call.roundTrip), ModifyResponse: func(resp *http.Response) error { return call.prepareResponse(resp, cancel) }, ErrorHandler: func(w http.ResponseWriter, r *http.Request, err error) {
		status, kind := 502, "upstream_unavailable"
		switch {
		case clientContext.Err() != nil:
			return
		case errors.Is(context.Cause(ctx), context.DeadlineExceeded), errors.Is(context.Cause(ctx), errIdle), isTimeout(err):
			status, kind = 504, "upstream_timeout"
		case call.record.ErrorType == "channel_capacity":
			status, kind = 429, "channel_capacity"
		case call.record.ErrorType == "channel_unavailable":
			status, kind = 503, "channel_unavailable"
		case call.active != nil && call.attempt().ErrorType == "upstream_auth":
			status, kind = 503, "upstream_auth"
		}
		s.log.Warn("upstream_request_failed", "request_id", id, "type", kind, "error", err)
		if out.Status() == 0 {
			w.Header().Set("X-Request-ID", id)
			// A pre-commit error reply has its own bounded write after the model budget expires.
			out.mu.Lock()
			out.total = time.Time{}
			out.mu.Unlock()
			writeError(w, status, kind, "model call failed; inspect X-Request-ID")
		}
	}}
	// ReverseProxy appends response headers. Both final response paths set the ID.
	out.Header().Del("X-Request-ID")
	proxy.ServeHTTP(out, r.WithContext(ctx))
	if out.Status() != 0 && ctx.Err() == nil {
		_ = out.FlushError()
	}
}

func minTime(a, b time.Time) time.Time {
	if a.Before(b) {
		return a
	}
	return b
}
