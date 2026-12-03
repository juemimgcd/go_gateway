package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

type captureStore struct {
	usageStore
	records chan Record
	save    func(context.Context, Record) error
}

func (s *captureStore) Ping(context.Context) error { return nil }
func (s *captureStore) Save(ctx context.Context, r Record) error {
	s.records <- r
	if s.save != nil {
		return s.save(ctx, r)
	}
	return nil
}

type gatewayFixture struct {
	app   *Server
	store *captureStore
	url   string
}

func newFixture(t *testing.T, protocol string, urls []string, configure func(*Config)) gatewayFixture {
	t.Helper()
	cfg, err := LoadConfig("testdata/legacy.yaml")
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("GATEWAY_API_KEY", "service")
	t.Setenv("GATEWAY_READ_KEY", "read")
	t.Setenv("GATEWAY_PREVIOUS_API_KEY", "previous")
	cfg.Channels = nil
	model := Model{Model: "upstream", Stream: true, Tools: true, Pricing: Pricing{Basis: "api", InputPricing: "flat", Currency: "CNY", Input: "2", Output: "8"}}
	for i, u := range urls {
		id := fmt.Sprint("ch", i)
		env := fmt.Sprint("MOCK_KEY_", i)
		t.Setenv(env, "provider")
		cfg.Channels = append(cfg.Channels, Channel{ID: id, APIKeyEnv: env, Protocol: protocol, BaseURL: u, MaxInflight: 4, Enabled: true})
		model.Channels = append(model.Channels, id)
	}
	cfg.Models = map[string]Model{"m": model}
	if configure != nil {
		configure(cfg)
	}
	store := &captureStore{records: make(chan Record, 32)}
	app, err := NewServer(cfg, store, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(app.Handler())
	t.Cleanup(func() { app.Drain(); ts.Close(); app.Wait() })
	return gatewayFixture{app, store, ts.URL}
}

func (g gatewayFixture) post(t *testing.T, path, body string) (int, string, http.Header) {
	t.Helper()
	req, err := http.NewRequest("POST", g.url+path, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer service")
	req.Header.Set("Cookie", "private=1")
	req.Header.Set("Idempotency-Key", "private")
	req.Header.Set("X-Run-ID", "run")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return resp.StatusCode, string(data), resp.Header
}
func (g gatewayFixture) record(t *testing.T) Record {
	t.Helper()
	select {
	case r := <-g.store.records:
		return r
	case <-time.After(3 * time.Second):
		t.Fatal("record was not saved")
		return Record{}
	}
}

const basicRequest = `{"model":"m","input":"hello"}`
const goodResponse = `{"status":"completed","usage":{"input_tokens":10000,"output_tokens":2000}}`

func TestRoutingAttempts(t *testing.T) {
	for _, tc := range []struct {
		first                                  string
		missingB                               bool
		status, requestsA, requestsB, attempts int
	}{
		{"missing", false, 200, 0, 1, 1}, {"dial", false, 200, 0, 1, 2}, {"dial", true, 502, 0, 0, 1}, {"missing", true, 503, 0, 0, 0}, {"429", false, 429, 1, 0, 1}, {"500", false, 500, 1, 0, 1}, {"401", false, 503, 1, 0, 1}, {"redirect", false, 502, 1, 0, 1}, {"timeout", false, 504, 1, 0, 1},
	} {
		t.Run(fmt.Sprintf("%s/%t", tc.first, tc.missingB), func(t *testing.T) {
			var hitsA, hitsB atomic.Int32
			a := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				hitsA.Add(1)
				io.Copy(io.Discard, r.Body)
				switch tc.first {
				case "429":
					w.WriteHeader(429)
				case "500":
					w.WriteHeader(500)
				case "401":
					w.WriteHeader(401)
				case "redirect":
					http.Redirect(w, r, "/secret", 302)
				case "timeout":
					<-r.Context().Done()
				}
				fmt.Fprint(w, "private error")
			}))
			defer a.Close()
			if tc.first == "dial" {
				a.Close()
			}
			b := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				hitsB.Add(1)
				if r.Header.Get("Authorization") != "Bearer provider" || r.Header.Get("Cookie") != "" || r.Header.Get("Idempotency-Key") != "" || r.Header.Get("X-Run-ID") != "" {
					t.Error("wrong upstream headers")
				}
				var body struct{ Model string }
				if json.NewDecoder(r.Body).Decode(&body) != nil || body.Model != "upstream" {
					t.Error("wrong upstream model")
				}
				w.Header().Set("Content-Type", "application/json")
				w.Header().Set("Set-Cookie", "private")
				fmt.Fprint(w, goodResponse)
			}))
			defer b.Close()
			g := newFixture(t, "responses", []string{a.URL, b.URL}, func(c *Config) { c.Timeouts.Headers = 200 * time.Millisecond })
			if tc.first == "missing" {
				t.Setenv("MOCK_KEY_0", "")
			}
			if tc.missingB {
				t.Setenv("MOCK_KEY_1", "")
			}
			status, body, headers := g.post(t, "/v1/responses", basicRequest)
			record := g.record(t)
			if status != tc.status || int(hitsA.Load()) != tc.requestsA || int(hitsB.Load()) != tc.requestsB || len(record.Attempts) != tc.attempts || record.Status != status || headers.Get("X-Request-ID") != record.ID || headers.Get("Set-Cookie") != "" || strings.Contains(body, "private") {
				t.Fatalf("status=%d hits=%d/%d record=%+v body=%q", status, hitsA.Load(), hitsB.Load(), record, body)
			}
			if tc.first == "dial" {
				a := record.Attempts[0]
				if a.Execution != "not_sent" || a.ErrorType != "connect" || a.Number != 1 || a.Usage.Cost == nil {
					t.Fatalf("bad dial attempt %+v", a)
				}
			}
			if status == 200 {
				a := record.Attempts[len(record.Attempts)-1]
				if a.Execution != "response_received" || record.Outcome != "completed" || a.Usage.Cost == nil || *a.Usage.Cost != "0.036000000" {
					t.Fatalf("bad successful attempt %+v", a)
				}
			}
			for _, ch := range g.app.channels {
				if len(ch.slots) != 0 {
					t.Fatal("channel lease leaked")
				}
			}
		})
	}
}
func TestCapabilityBoundary(t *testing.T) {
	g := newFixture(t, "responses", []string{"http://127.0.0.1:1"}, nil)
	for _, body := range []string{`{"model":"m","input":[{"type":"input_image"}]}`, `{"model":"m","input":[{"content":[{"type":"input_file"}]}]}`, `{"model":"m","input":"x","tool_choice":{"type":"web_search"}}`, `{"model":"m","input":"x","background":true}`, `{"model":"m","input":null}`} {
		s, _, _ := g.post(t, "/v1/responses", body)
		if s != 400 {
			t.Fatalf("got %d for %s", s, body)
		}
	}
}
func TestPersistBlocksOnlyIngress(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, goodResponse)
	}))
	defer up.Close()
	g := newFixture(t, "responses", []string{up.URL}, func(c *Config) { c.Limits.MaxActiveHandlers = 1 })
	release := make(chan struct{})
	g.store.save = func(ctx context.Context, r Record) error {
		select {
		case <-release:
		case <-ctx.Done():
		}
		return errors.New("database offline")
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		s, body, _ := g.post(t, "/v1/responses", basicRequest)
		if s != 200 || body != goodResponse {
			t.Errorf("model response changed %d %s", s, body)
		}
	}()
	g.record(t)
	s, _, _ := g.post(t, "/v1/responses", basicRequest)
	if s != 429 || len(g.app.slots) != 0 || len(g.app.handlers) != 1 {
		t.Error("incorrect lease ownership during persistence")
	}
	close(release)
	<-done
	g.app.Drain()
	g.app.Wait()
	if g.app.storeStatus.Load() != "write_failed" || g.app.persistFailures.Load() != 1 || len(g.app.handlers) != 0 {
		t.Fatal("missing persistence degradation")
	}
}

func TestUpstreamIdleAndTotalTimeout(t *testing.T) {
	for _, tc := range []struct {
		name        string
		idle, total time.Duration
		kind        string
	}{{"idle", 40 * time.Millisecond, 2 * time.Second, "upstream_idle"}, {"total", 2 * time.Second, 80 * time.Millisecond, "total_timeout"}} {
		t.Run(tc.name, func(t *testing.T) {
			var hits atomic.Int32
			up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				hits.Add(1)
				io.Copy(io.Discard, r.Body)
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(200)
				w.(http.Flusher).Flush()
				<-r.Context().Done()
			}))
			defer up.Close()
			g := newFixture(t, "responses", []string{up.URL, up.URL}, func(c *Config) { c.Timeouts.Idle = tc.idle; c.Timeouts.Total = tc.total })
			s, b, _ := g.post(t, "/v1/responses", basicRequest)
			r := g.record(t)
			if s != 504 || !strings.Contains(b, "upstream_timeout") || r.ErrorType != tc.kind || hits.Load() != 1 {
				t.Fatalf("%d %s %+v", s, b, r)
			}
		})
	}
}

func TestSlowDownstreamWriteDeadline(t *testing.T) {
	ended := make(chan struct{})
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer close(ended)
		io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "text/event-stream")
		event := "data: " + `{"type":"response.output_text.delta","delta":"` + strings.Repeat("x", 32<<10) + `"}` + "\n\n"
		for r.Context().Err() == nil {
			if _, err := io.WriteString(w, event); err != nil {
				return
			}
			w.(http.Flusher).Flush()
		}
	}))
	defer up.Close()
	g := newFixture(t, "responses", []string{up.URL}, func(c *Config) { c.Timeouts.Write = 60 * time.Millisecond; c.Timeouts.Total = 5 * time.Second })
	conn, err := net.Dial("tcp", strings.TrimPrefix(g.url, "http://"))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if err := conn.(*net.TCPConn).SetReadBuffer(4096); err != nil {
		t.Fatal(err)
	}
	body := `{"model":"m","input":"x","stream":true}`
	_, err = fmt.Fprintf(conn, "POST /v1/responses HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer service\r\nContent-Length: %d\r\n\r\n%s", len(body), body)
	if err != nil {
		t.Fatal(err)
	}
	r := g.record(t)
	if r.ErrorType != "downstream_write" || r.Outcome != "interrupted" {
		t.Fatalf("slow downstream %+v", r)
	}
	select {
	case <-ended:
	case <-time.After(time.Second):
		t.Fatal("upstream not closed")
	}
}
func TestJSONRelayAndBounds(t *testing.T) {
	for _, tc := range []struct {
		name, protocol, body, outcome string
		status                        int
	}{
		{"chat", "chat_completions", `{"choices":[{"finish_reason":"stop","message":{"content":"hello"}}],"usage":{"prompt_tokens":"invalid"}}`, "completed", 200},
		{"missing-message", "chat_completions", `{"choices":[{"finish_reason":"stop"}]}`, "failed", 502},
		{"empty-stop", "chat_completions", `{"choices":[{"finish_reason":"stop","message":{}}]}`, "failed", 502},
		{"missing-tools", "chat_completions", `{"choices":[{"finish_reason":"tool_calls","message":{"content":null}}]}`, "failed", 502},
		{"bad-tool-args", "chat_completions", `{"choices":[{"finish_reason":"tool_calls","message":{"tool_calls":[{"id":"c","type":"function","function":{"name":"search","arguments":"{"}}]}}]}`, "failed", 502},
		{"complete-tool", "chat_completions", `{"choices":[{"finish_reason":"tool_calls","message":{"content":null,"tool_calls":[{"id":"c","type":"function","function":{"name":"search","arguments":"{}"}}]}}]}`, "completed", 200},
		{"refusal", "chat_completions", `{"choices":[{"finish_reason":"stop","message":{"role":"assistant","refusal":"declined","content":null}}]}`, "completed", 200},
		{"filtered", "chat_completions", `{"choices":[{"finish_reason":"content_filter","message":{"content":null}}]}`, "incomplete", 200},
		{"incomplete", "responses", `{"status":"incomplete","incomplete_details":{"reason":"max_output_tokens"}}`, "incomplete", 200},
		{"queued", "responses", `{"status":"queued"}`, "failed", 502}, {"large", "responses", strings.Repeat("x", 2048), "failed", 502},
	} {
		t.Run(tc.name, func(t *testing.T) {
			up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				io.WriteString(w, tc.body)
			}))
			defer up.Close()
			g := newFixture(t, tc.protocol, []string{up.URL}, func(c *Config) { c.Limits.ResponseBytes = 512 })
			path, req := "/v1/responses", basicRequest
			if tc.protocol == "chat_completions" {
				path, req = "/v1/chat/completions", `{"model":"m","messages":[{"role":"user","content":"x"}],"response_format":{"type":"text"}}`
			}
			s, b, _ := g.post(t, path, req)
			r := g.record(t)
			if s != tc.status || r.Outcome != tc.outcome || s == 200 && b != tc.body {
				t.Fatalf("%d %q %+v", s, b, r)
			}
		})
	}
}

func TestCodexRequestAndResponse(t *testing.T) {
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "mock.json")
	if err := saveCredentials(path, Credentials{"mock-access", "mock-refresh", "mock-account", time.Now().Add(time.Hour)}); err != nil {
		t.Fatal(err)
	}
	var hits atomic.Int32
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		var body struct {
			Input         []map[string]any
			Store, Stream bool
			Model         string
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil || len(body.Input) != 3 || body.Input[0]["role"] != "developer" || body.Input[1]["encrypted_content"] != "fixture" || body.Input[2]["call_id"] != "abc" || body.Store || !body.Stream || r.URL.Path != "/codex/responses" || r.Header.Get("chatgpt-account-id") != "mock-account" || r.Header.Get("Authorization") != "Bearer mock-access" {
			t.Error("incorrect Codex adaptation", body, err)
		}
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, "data: "+`{"type":"response.done","sequence_number":3,"response":{"id":"r","output":[{"type":"function_call","call_id":"next","arguments":"{}"}],"usage":{"input_tokens":2,"output_tokens":1}}}`+"\n\n")
	}))
	defer up.Close()
	g := newFixture(t, "codex", []string{up.URL}, func(c *Config) {
		c.Channels[0].CredentialFile = path
		m := c.Models["m"]
		m.Pricing = Pricing{Basis: "subscription"}
		c.Models["m"] = m
	})
	for _, stream := range []bool{false, true} {
		req := fmt.Sprintf(`{"model":"m","stream":%t,"input":[{"role":"system","content":"hi"},{"type":"reasoning","encrypted_content":"fixture"},{"type":"function_call_output","call_id":"abc","output":"ok"}]}`, stream)
		s, b, _ := g.post(t, "/v1/responses", req)
		r := g.record(t)
		if s != 200 || !strings.Contains(b, `"call_id":"next"`) || !strings.Contains(b, `"status":"completed"`) || strings.Contains(b, "event: response.completed") != stream || r.Outcome != "completed" || r.Attempts[0].Usage.Cost != nil || r.Attempts[0].Usage.Source != "provider" {
			t.Fatalf("wrong Codex response %d %s %+v", s, b, r)
		}
	}
	if hits.Load() != 2 {
		t.Fatal("unexpected Codex calls", hits.Load())
	}
}

func TestFailoverStreamMetricsAndCapacity(t *testing.T) {
	dead := httptest.NewServer(http.NotFoundHandler())
	dead.Close()
	var hits atomic.Int32
	live := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"hi\"}}]}\n\n")
		w.(http.Flusher).Flush()
		fmt.Fprint(w, "data: {\"choices\":[{\"index\":0,\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n")
	}))
	defer live.Close()
	g := newFixture(t, "chat_completions", []string{dead.URL, live.URL}, func(c *Config) { c.Channels[1].MaxInflight = 1 })
	body := `{"model":"m","stream":true,"messages":[{"role":"user","content":"hi"}]}`
	ch := g.app.channels["ch1"]
	epoch, r := ch.acquire()
	if r != "" {
		t.Fatal(r)
	}
	s, _, _ := g.post(t, "/v1/chat/completions", body)
	rec := g.record(t)
	ch.release(epoch, "", 0)
	if s != 502 || len(rec.Attempts) != 1 || rec.ErrorType != "connect" || hits.Load() != 0 {
		t.Fatal("lost actual dial failure", s, rec)
	}
	s, b, _ := g.post(t, "/v1/chat/completions", body)
	rec = g.record(t)
	if s != 200 || !strings.Contains(b, "[DONE]") || len(rec.Attempts) != 2 || rec.Outcome != "completed" || hits.Load() != 1 {
		t.Fatal("stream failover", rec)
	}
	g.app.metricsMu.Lock()
	defer g.app.metricsMu.Unlock()
	if g.app.metrics[`model="m",channel="ch0"`].firstOutputCount != 0 || g.app.metrics[`model="m",channel="ch1"`].firstOutputCount != 1 || g.app.latencies["m"].outputs != 1 {
		t.Fatal("counted first output for an attempt that never produced output")
	}
}
