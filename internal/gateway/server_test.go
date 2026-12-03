package gateway

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

func TestCircuitEpochAndProbe(t *testing.T) {
	c := channelState{config: Channel{Enabled: true}, slots: make(chan struct{}, 4)}
	old, _ := c.acquire()
	for _, kind := range []string{"connect", "invalid_request", "upstream_server", "cancelled", "interrupted"} {
		g, reason := c.acquire()
		if reason != "" {
			t.Fatal(reason)
		}
		c.release(g, kind, 0)
	}
	c.release(old, "", 0)
	if _, reason := c.acquire(); reason != "channel_unavailable" {
		t.Fatal("old success cleared circuit")
	}
	c.until = time.Now().Add(-time.Second)
	for _, neutral := range []string{"invalid_request", "cancelled"} {
		g, reason := c.acquire()
		if reason != "" {
			t.Fatal(reason)
		}
		if _, r := c.acquire(); r == "" {
			t.Fatal("two probes")
		}
		c.release(g, neutral, 0)
	}
	g, _ := c.acquire()
	c.release(g, "", 0)
	if c.failures != 0 || !c.until.IsZero() {
		t.Fatal("probe did not close circuit")
	}
	a, _ := c.acquire()
	b, _ := c.acquire()
	c.release(b, "upstream_rate_limit", time.Minute)
	c.release(a, "", 0)
	if c.rateUntil.Before(time.Now()) || len(c.slots) != 0 {
		t.Fatal("lost cooldown or leaked slot")
	}
}
func TestCancelAndDrain(t *testing.T) {
	entered, stopped := make(chan struct{}), make(chan struct{})
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body)
		close(entered)
		<-r.Context().Done()
		close(stopped)
	}))
	defer up.Close()
	g := newFixture(t, "responses", []string{up.URL}, nil)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, "POST", g.url+"/v1/responses", strings.NewReader(basicRequest))
	req.Header.Set("Authorization", "Bearer service")
	done := make(chan struct{})
	go func() {
		resp, _ := http.DefaultClient.Do(req)
		if resp != nil {
			resp.Body.Close()
		}
		close(done)
	}()
	<-entered
	g.app.Drain()
	s, body, _ := g.post(t, "/v1/responses", basicRequest)
	if s != 503 || !strings.Contains(body, "gateway_draining") || g.app.ready() {
		t.Error("bad drain contract")
	}
	cancel()
	<-done
	select {
	case <-stopped:
	case <-time.After(time.Second):
		t.Fatal("upstream not cancelled")
	}
	r := g.record(t)
	g.app.Wait()
	if r.Outcome != "cancelled" || len(r.Attempts) != 1 || len(g.app.handlers)+len(g.app.slots)+len(g.app.channels["ch0"].slots) != 0 {
		t.Fatalf("cancel leaked %+v", r)
	}
}
func TestStreamWriteDeadline(t *testing.T) {
	for _, version := range []string{"HTTP/1.1", "HTTP/2.0"} {
		t.Run(version, func(t *testing.T) {
			up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "text/event-stream")
				fmt.Fprint(w, "data: {\"type\":\"response.output_text.delta\",\"delta\":\"a\"}\n\n")
				w.(http.Flusher).Flush()
				time.Sleep(90 * time.Millisecond)
				fmt.Fprint(w, "data: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\"}}\n\n")
			}))
			defer up.Close()
			g := newFixture(t, "responses", []string{up.URL}, func(c *Config) { c.Timeouts.Write = 25 * time.Millisecond })
			downstream := httptest.NewUnstartedServer(g.app.Handler())
			downstream.EnableHTTP2 = version == "HTTP/2.0"
			downstream.StartTLS()
			defer downstream.Close()
			req, _ := http.NewRequest("POST", downstream.URL+"/v1/responses", strings.NewReader(`{"model":"m","input":"x","stream":true}`))
			req.Header.Set("Authorization", "Bearer service")
			resp, err := downstream.Client().Do(req)
			if err != nil {
				t.Fatal(err)
			}
			defer resp.Body.Close()
			body, err := io.ReadAll(resp.Body)
			if err != nil || !strings.Contains(string(body), "response.completed") || resp.Proto != version || g.record(t).Outcome != "completed" {
				t.Fatalf("%s incomplete stream %s %v", resp.Proto, body, err)
			}
		})
	}
}

func TestAdmissionLimitsAndAuth(t *testing.T) {
	block := make(chan struct{})
	entered := make(chan struct{})
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(entered)
		<-block
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, goodResponse)
	}))
	defer up.Close()
	g := newFixture(t, "responses", []string{up.URL}, func(c *Config) {
		c.Limits.MaxActiveHandlers = 2
		c.Channels[0].MaxInflight = 1
		c.Limits.RequestsPerMinute = 2
		c.Limits.RequestBytes = 128
	})
	for _, tc := range []struct {
		path, key string
		status    int
	}{{"/readyz", "service", 401}, {"/v1/models", "read", 401}, {"/metrics", "read", 200}, {"/v1/models", "previous", 200}} {
		req, _ := http.NewRequest("GET", g.url+tc.path, nil)
		req.Header.Set("Authorization", "Bearer "+tc.key)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != tc.status {
			t.Errorf("%s %d", tc.path, resp.StatusCode)
		}
	}
	s, b, _ := g.post(t, "/v1/responses", strings.Repeat("x", 200))
	if s != 413 || !strings.Contains(b, "request_too_large") {
		t.Error(s, b)
	}
	done := make(chan struct{})
	go func() { defer close(done); g.post(t, "/v1/responses", basicRequest) }()
	<-entered
	s, b, _ = g.post(t, "/v1/responses", basicRequest)
	if s != 429 || !strings.Contains(b, "channel_capacity") {
		t.Error(s, b)
	}
	s, _, h := g.post(t, "/v1/responses", basicRequest)
	if s != 429 || h.Get("Retry-After") == "" {
		t.Error("missing RPM retry delay")
	}
	close(block)
	<-done
	g.app.Drain()
	g.app.Wait()
	if len(g.app.handlers)+len(g.app.slots) != 0 {
		t.Fatal("leaked slots")
	}
}

func TestStaleCredentialRejectionRequiresRestart(t *testing.T) {
	c := channelState{config: Channel{Enabled: true}, slots: make(chan struct{}, 2)}
	stale, _ := c.acquire()
	current, _ := c.acquire()
	c.release(current, "upstream_rate_limit", 0)
	c.release(stale, "upstream_auth", 0)
	if !c.disabled {
		t.Fatal("conservative credential disable policy was lost")
	}
}

func TestSlowUploadReservesOnlyIngress(t *testing.T) {
	g := newFixture(t, "responses", []string{"http://127.0.0.1:1"}, func(c *Config) { c.Limits.MaxActiveHandlers = 1; c.Timeouts.Total = 500 * time.Millisecond })
	conn, err := net.Dial("tcp", strings.TrimPrefix(g.url, "http://"))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	conn.SetDeadline(time.Now().Add(2 * time.Second))
	// Expect/Continue provides a real-socket barrier when the handler starts reading.
	fmt.Fprint(conn, "POST /v1/responses HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer service\r\nContent-Length: 512\r\nExpect: 100-continue\r\n\r\n")
	reader := bufio.NewReader(conn)
	res, err := http.ReadResponse(reader, nil)
	if err != nil || res.StatusCode != 100 {
		t.Fatalf("expected continue: %v %v", res, err)
	}
	s, _, _ := g.post(t, "/v1/responses", basicRequest)
	if s != 429 || len(g.app.slots) != 0 || len(g.store.records) != 0 {
		t.Fatal("slow upload reached model admission")
	}
	res, err = http.ReadResponse(reader, nil)
	if err != nil || res.StatusCode != 408 {
		t.Fatalf("slow upload should expire: %v %v", res, err)
	}
	res.Body.Close()
	g.app.Drain()
	g.app.Wait()
	if len(g.app.handlers) != 0 {
		t.Fatal("upload slot leaked")
	}
}

type stalledMetrics struct {
	*httptest.ResponseRecorder
	entered, release chan struct{}
}

func (w *stalledMetrics) Write(b []byte) (int, error) {
	if strings.HasPrefix(string(b), "gateway_requests_total") {
		close(w.entered)
		<-w.release
	}
	return w.ResponseRecorder.Write(b)
}
func TestSlowMetricsDoesNotBlockAccounting(t *testing.T) {
	g := newFixture(t, "responses", []string{"http://127.0.0.1:1"}, nil)
	g.app.requests["model=\"m\",outcome=\"completed\""] = 1
	w := &stalledMetrics{httptest.NewRecorder(), make(chan struct{}), make(chan struct{})}
	done := make(chan struct{})
	go func() { defer close(done); g.app.prometheus(w, httptest.NewRequest("GET", "/metrics", nil)) }()
	<-w.entered
	defer func() { close(w.release); <-done }()
	if !g.app.metricsMu.TryLock() {
		t.Fatal("metrics holds accounting lock during write")
	}
	g.app.metricsMu.Unlock()
}

func TestProviderErrorSurvivesDeliveryFailure(t *testing.T) {
	for _, tc := range []struct {
		status int
		kind   string
	}{{401, "upstream_auth"}, {403, "upstream_permission_denied"}, {429, "upstream_rate_limit"}, {503, "upstream_server"}} {
		for _, delivery := range []string{"cancelled", "downstream_write"} {
			t.Run(fmt.Sprintf("%d/%s", tc.status, delivery), func(t *testing.T) {
				ch := &channelState{config: Channel{Enabled: true}, slots: make(chan struct{}, 1)}
				epoch, _ := ch.acquire()
				call := generationCall{server: &Server{cfg: &Config{}}, input: &generationRequest{}, active: ch, epoch: epoch, started: time.Now(), record: Record{Attempts: []Attempt{{Status: tc.status}}}}
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				resp := &http.Response{StatusCode: tc.status, Header: http.Header{"Retry-After": []string{"30"}}, Body: http.NoBody}
				_ = call.prepareResponse(resp, nil)
				out := &downstream{}
				if delivery == "cancelled" {
					cancel()
				} else {
					out.writeTimeout = true
				}
				call.finish(ctx, out, ctx)
				if call.record.ErrorType != delivery || call.attempt().UpstreamErrorType != tc.kind || len(ch.slots) != 0 {
					t.Fatalf("lost classification or lease: %+v", call.record)
				}
				if ch.disabled != (tc.status == 401) || tc.status == 429 && !ch.rateUntil.After(time.Now()) || tc.status == 503 && ch.failures != 1 {
					t.Fatalf("channel ignored %s", tc.kind)
				}
			})
		}
	}
}

type queryStore struct {
	usageStore
	result func(context.Context) error
}

func (s queryStore) Request(ctx context.Context, _, _ string) (json.RawMessage, error) {
	return json.RawMessage(`{}`), s.result(ctx)
}
func (s queryStore) Summarize(ctx context.Context, _, _ *time.Time, _, _, _, _ string) (Totals, error) {
	return Totals{Requests: 1}, s.result(ctx)
}
func TestReadQueryHealth(t *testing.T) {
	g := newFixture(t, "responses", []string{"http://127.0.0.1:1"}, func(c *Config) { c.Timeouts.Persist = 20 * time.Millisecond })
	for _, path := range []string{"/internal/requests/abc", "/internal/usage", "/internal/runs/run/usage?application_id=legacy"} {
		t.Run(path, func(t *testing.T) {
			for _, tc := range []struct {
				mode, initial, want string
				http                int
			}{
				{"cancel", "ok", "ok", 0}, {"timeout", "ok", "query_failed", 504}, {"db", "ok", "query_failed", 503},
				{"ok", "query_failed", "ok", 200}, {"ok", "write_failed", "write_failed", 200},
				{"db", "write_failed", "write_failed", 503}, {"schema", "ok", "schema_incompatible", 503},
			} {
				ctx, cancel := context.WithCancel(context.Background())
				g.app.storeStatus.Store(tc.initial)
				g.app.store = queryStore{g.store, func(ctx context.Context) error {
					switch tc.mode {
					case "cancel":
						cancel()
						return ctx.Err()
					case "timeout":
						<-ctx.Done()
						return ctx.Err()
					case "db":
						return io.ErrUnexpectedEOF
					case "schema":
						return &pgconn.PgError{Code: "42P01"}
					default:
						return nil
					}
				}}
				req := httptest.NewRequestWithContext(ctx, "GET", path, nil)
				req.Header.Set("Authorization", "Bearer read")
				w := httptest.NewRecorder()
				g.app.Handler().ServeHTTP(w, req)
				cancel()
				if g.app.storeStatus.Load() != tc.want || tc.http != 0 && w.Code != tc.http || tc.http == 0 && w.Body.Len() != 0 {
					t.Fatalf("%s from %s: status=%s http=%d body=%s", tc.mode, tc.initial, g.app.storeStatus.Load(), w.Code, w.Body)
				}
			}
		})
	}
}

func TestChannelAvailabilityMetrics(t *testing.T) {
	g := newFixture(t, "responses", []string{"http://127.0.0.1:1", "http://127.0.0.1:1", "http://127.0.0.1:1", "http://127.0.0.1:1", "http://127.0.0.1:1"}, func(c *Config) { c.Channels[0].Enabled = false })
	g.app.channels["ch1"].disabled = true
	g.app.channels["ch2"].until = time.Now().Add(time.Minute)
	g.app.channels["ch3"].rateUntil = time.Now().Add(time.Minute)
	w := httptest.NewRecorder()
	g.app.prometheus(w, nil)
	for i := range 5 {
		enabled, unavailable := 1, 1
		if i == 0 {
			enabled = 0
		}
		if i == 4 {
			unavailable = 0
		}
		for name, value := range map[string]int{"enabled": enabled, "unavailable": unavailable} {
			want := fmt.Sprintf("gateway_channel_%s{channel=\"ch%d\"} %d\n", name, i, value)
			if !strings.Contains(w.Body.String(), want) {
				t.Error("missing metric", want)
			}
		}
	}
}
