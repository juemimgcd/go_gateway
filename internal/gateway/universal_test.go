package gateway

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestUniversalAccessAndRouting(t *testing.T) {
	cfg, err := LoadConfig("../../config.example.yaml")
	if err != nil {
		t.Fatal(err)
	}
	var hits atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		b, _ := io.ReadAll(r.Body)
		if !strings.Contains(string(b), `"store":false`) || !strings.Contains(string(b), "REPLACE_WITH_VERIFIED_RESPONSES_MODEL") || r.Header.Get("Authorization") != "Bearer provider" {
			t.Errorf("unexpected upstream request %s", b)
		}
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, goodResponse)
	}))
	defer upstream.Close()
	cfg.Channels[0].BaseURL = upstream.URL
	t.Setenv("OPENAI_UPSTREAM_KEY", "provider")
	t.Setenv("GATEWAY_ADMIN_READ_KEY", "admin")
	t.Setenv("DEMO_GATEWAY_KEY", "app")
	app, err := NewServer(cfg, &captureStore{records: make(chan Record, 8)}, slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(app.Handler())
	defer server.Close()
	for _, tc := range []struct {
		key, body string
		status    int
	}{
		{"admin", `{"model":"general-response","input":"x"}`, 401},
		{"app", `{"model":"unlisted","input":"x"}`, 403},
		{"app", `{"model":"general-response","input":"x","previous_response_id":"other"}`, 400},
		{"app", `{"model":"general-response","input":"x","model":"general-response"}`, 400},
		{"app", `{"model":"general-response","input":[{"type":"function_call_output","call_id":"c","output":"done"}]}`, 200},
	} {
		req, _ := http.NewRequest("POST", server.URL+"/v1/responses", strings.NewReader(tc.body))
		req.Header.Set("Authorization", "Bearer "+tc.key)
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		b, _ := io.ReadAll(res.Body)
		res.Body.Close()
		if res.StatusCode != tc.status {
			t.Errorf("%d %s", res.StatusCode, b)
		}
	}
	if hits.Load() != 1 {
		t.Fatal("upstream calls", hits.Load())
	}
}

func TestApplicationLimitsScopesAndCatalog(t *testing.T) {
	cfg, err := LoadConfig("../../config.example.yaml")
	if err != nil {
		t.Fatal(err)
	}
	cfg.Applications[0].Limits.RPM = 1
	b := cfg.Applications[0]
	b.ID = "other"
	b.Models = []string{"general-chat"}
	cfg.Applications = append(cfg.Applications, b)
	add := func(id, app string, models, scopes []string, enabled bool, expires *time.Time) {
		k := GatewayKey{ID: id, Env: strings.ToUpper(id), Enabled: &enabled, App: app, Models: models, Scopes: scopes, Expires: expires}
		cfg.GatewayKeys = append(cfg.GatewayKeys, k)
		t.Setenv(k.Env, id)
	}
	invoke := []string{"inference:invoke"}
	expired := time.Now().Add(-time.Minute)
	add("rotation", "demo-app", []string{"general-response"}, invoke, true, nil)
	add("second", "other", nil, invoke, true, nil)
	add("empty", "demo-app", []string{}, invoke, true, nil)
	add("reader", "demo-app", nil, []string{"usage:read"}, true, nil)
	add("disabled", "demo-app", nil, invoke, false, nil)
	add("expired", "demo-app", nil, invoke, true, &expired)
	t.Setenv("GATEWAY_ADMIN_READ_KEY", "ops")
	t.Setenv("DEMO_GATEWAY_KEY", "main")
	t.Setenv("OPENAI_UPSTREAM_KEY", "")
	t.Setenv("ANTHROPIC_UPSTREAM_KEY", "")
	store := &captureStore{records: make(chan Record, 4)}
	app, err := NewServer(cfg, store, slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(app.Handler())
	defer ts.Close()
	for _, tc := range []struct {
		key, path, body string
		status          int
		models          []string
	}{
		{"rotation", "/v1/models", "", 200, []string{"general-response"}}, {"second", "/v1/models", "", 200, []string{"general-chat"}}, {"empty", "/v1/models", "", 200, []string{}},
		{"reader", "/v1/models", "", 403, nil}, {"rotation", "/gateway/v1/usage", "", 403, nil}, {"reader", "/internal/usage", "", 401, nil}, {"disabled", "/v1/models", "", 401, nil}, {"expired", "/v1/models", "", 401, nil},
		{"main", "/v1/responses", `{"model":"general-response","input":"x"}`, 503, nil}, {"rotation", "/v1/responses", `{"model":"general-response","input":"x"}`, 429, nil},
		{"second", "/v1/chat/completions", `{"model":"general-chat","messages":[{"role":"user","content":"hi"}]}`, 503, nil},
	} {
		method := "GET"
		if tc.body != "" {
			method = "POST"
		}
		req, _ := http.NewRequest(method, ts.URL+tc.path, strings.NewReader(tc.body))
		req.Header.Set("Authorization", "Bearer "+tc.key)
		req.Header.Set("X-Application-ID", "fake")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		raw, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != tc.status {
			t.Fatalf("%s %s: %d %s", tc.key, tc.path, resp.StatusCode, raw)
		}
		if tc.models != nil {
			var catalog struct{ Data []struct{ ID string } }
			if err := json.Unmarshal(raw, &catalog); err != nil {
				t.Fatal(err)
			}
			var names []string
			for _, m := range catalog.Data {
				names = append(names, m.ID)
			}
			if !slices.Equal(names, tc.models) {
				t.Fatal("catalog", names)
			}
		}
	}
	for _, want := range []string{"demo-app", "other"} {
		select {
		case r := <-store.records:
			if r.Application != want || r.RunID != "" || len(r.Attempts) != 0 {
				t.Fatal(r)
			}
		case <-time.After(time.Second):
			t.Fatal("missing record")
		}
	}
	for _, secret := range []string{"main", "ops"} {
		t.Setenv("ROTATION", secret)
		if _, e := NewServer(cfg, store, slog.Default()); e == nil {
			t.Fatal("accepted duplicate secret")
		}
	}
}

func TestNativeStreamObservationAndLimits(t *testing.T) {
	payload := "data: " + strings.Repeat("x", 90) + "\r\n\r\n"
	for _, tc := range []struct {
		event   int
		total   int64
		unknown bool
	}{{128, 512, true}, {32, 512, false}, {128, 60, false}} {
		o := &observer{}
		s := nativeStream{source: bufio.NewReader(strings.NewReader(payload)), obs: o, eventLimit: tc.event, observeLimit: 32, remaining: tc.total}
		got, err := io.ReadAll(&s)
		if tc.unknown {
			if err != nil || string(got) != payload || o.outcome != "unknown" {
				t.Fatal(string(got), o.outcome, err)
			}
		} else if tc.total == 60 && !errors.Is(err, errStreamSize) || tc.total != 60 && !errors.Is(err, errEventSize) {
			t.Fatal("missing hard limit", err)
		}
	}
}

func TestChannelPriceApplicability(t *testing.T) {
	var raw object
	json.Unmarshal([]byte(`{"input_tokens":4000,"cache_read_input_tokens":6000,"cache_creation_input_tokens":1000,"cache_creation":{"ephemeral_5m_input_tokens":1000,"ephemeral_1h_input_tokens":0},"output_tokens":2000,"secret":"private"}`), &raw)
	p := Pricing{Basis: "token", Strategy: "anthropic_cache", Input: "2", Output: "8", Read: "0.2", Write5: "2.5", Write1: "4", Currency: "CNY"}
	u := messagesUsage(raw)
	u.calculate(p, "actual", "actual", "")
	if u.Cost == nil || *u.Cost != "0.027700000" || *u.Input != 11000 || strings.Contains(string(u.Raw), "private") {
		t.Fatalf("%+v", u)
	}
	for _, tt := range []struct {
		reason string
		change func(*Usage, *Pricing)
	}{
		{"reported_model", func(u *Usage, p *Pricing) { p.Applies.Models = []string{"different"} }},
		{"service_tier", func(u *Usage, p *Pricing) { p.Applies.Tiers = []string{"default"} }},
		{"input_range", func(u *Usage, p *Pricing) { n := int64(10); p.Applies.Max = &n }},
		{"usage_price_or_numeric_range", func(u *Usage, p *Pricing) { u.Write1 = nil }},
	} {
		v, price := messagesUsage(raw), p
		tt.change(&v, &price)
		v.calculate(price, "actual", "actual", "")
		if v.Cost != nil || v.UnknownReason != tt.reason {
			t.Fatalf("%s %+v", tt.reason, v)
		}
	}
	u = parseUsage([]byte(`{"input_tokens":10000,"input_tokens_details":{"cached_tokens":6000},"output_tokens":2000}`), false)
	u.calculate(Pricing{Basis: "token", Strategy: "openai_cache", Input: "3", Output: "12", Read: "0.3"}, "b", "b", "")
	if u.Cost == nil || *u.Cost != "0.037800000" {
		t.Fatal(u)
	}
}

func TestCandidateBindingsAtWire(t *testing.T) {
	var count atomic.Int32
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		count.Add(1)
		var f object
		if err := json.NewDecoder(r.Body).Decode(&f); err != nil || rawString(f["model"]) != "second-model" {
			t.Errorf("body %v %v", f, err)
		}
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, `{"model":"second-model","status":"completed","usage":{"input_tokens":10000,"output_tokens":2000,"input_tokens_details":{"cached_tokens":6000}}}`)
	}))
	defer up.Close()
	dead := httptest.NewServer(http.NotFoundHandler())
	dead.Close()
	cfg, err := LoadConfig("../../config.example.yaml")
	if err != nil {
		t.Fatal(err)
	}
	cfg.Channels[0].BaseURL = dead.URL
	second := cfg.Channels[0]
	second.ID = "fallback"
	second.BaseURL = up.URL
	cfg.Channels = append(cfg.Channels, second)
	k := routeKey{"responses", "general-response"}
	m := cfg.routeIndex[k]
	first := m.Bindings[m.Channels[0]]
	first.pricing = Pricing{ID: "price-a", Version: "1", Basis: "token", Strategy: "flat", Input: "2", Output: "8", Currency: "CNY"}
	m.Bindings[first.Channel] = first
	m.Channels = append(m.Channels, second.ID)
	m.Bindings[second.ID] = Binding{Channel: second.ID, Model: "second-model", pricing: Pricing{ID: "price-b", Version: "2", Basis: "token", Strategy: "openai_cache", Input: "3", Output: "12", Read: "0.3", Currency: "CNY"}}
	cfg.routeIndex[k] = m
	t.Setenv("DEMO_GATEWAY_KEY", "service")
	t.Setenv("GATEWAY_ADMIN_READ_KEY", "ops")
	t.Setenv("OPENAI_UPSTREAM_KEY", "up")
	store := &captureStore{records: make(chan Record, 1)}
	app, err := NewServer(cfg, store, slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(app.Handler())
	defer ts.Close()
	g := gatewayFixture{app, store, ts.URL}
	status, _, _ := g.post(t, "/v1/responses", `{"model":"general-response","input":"x"}`)
	r := g.record(t)
	if status != 200 || len(r.Attempts) != 2 || count.Load() != 1 {
		t.Fatal(status, r, count.Load())
	}
	a, b := r.Attempts[0], r.Attempts[1]
	if a.Pricing.ID != "price-a" || a.Usage.CostStatus != "not_billable" || b.Model != "second-model" || b.ReportedModel != b.Model || b.Pricing.ID != "price-b" || b.Usage.Cost == nil || *b.Usage.Cost != "0.037800000" {
		t.Fatal(r)
	}
}

func TestMessagesErrorAndVersion(t *testing.T) {
	cfg, err := LoadConfig("../../config.example.yaml")
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("DEMO_GATEWAY_KEY", "service")
	t.Setenv("GATEWAY_ADMIN_READ_KEY", "ops")
	app, err := NewServer(cfg, &captureStore{records: make(chan Record, 1)}, slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(app.Handler())
	defer ts.Close()
	for _, tc := range []struct {
		path, method, version, beta, bearer, body string
		status                                    int
	}{
		{"/v1/messages", "POST", "unknown", "", "", `{"model":"claude-text"}`, 400}, {"/v1/messages", "POST", "", "x", "", `{"model":"claude-text"}`, 400}, {"/v1/messages", "POST", "", "", "conflict", "{}", 401},
		{"/v1/messages/count_tokens", "POST", "", "", "", "{}", 404}, {"/v1/messages", "GET", "", "", "", "", 405},
		{"/v1/messages", "POST", "", "", "", `{"model":"claude-text","max_tokens":1,"messages":[{"role":"user","content":[{"type":"tool_result","tool_use_id":"id","content":[{"type":"image"}]}]}]}`, 400},
	} {
		req, _ := http.NewRequest(tc.method, ts.URL+tc.path, strings.NewReader(tc.body))
		req.Header.Set("x-api-key", "service")
		if tc.bearer != "" {
			req.Header.Set("Authorization", "Bearer "+tc.bearer)
		}
		if tc.version != "" {
			req.Header.Set("anthropic-version", tc.version)
		}
		if tc.beta != "" {
			req.Header.Set("anthropic-beta", tc.beta)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		var f object
		json.NewDecoder(resp.Body).Decode(&f)
		resp.Body.Close()
		if resp.StatusCode != tc.status || rawString(f["type"]) != "error" || len(f["error"]) == 0 {
			t.Fatal(tc, f)
		}
	}
}

func TestReasoningAndFormatContracts(t *testing.T) {
	cfg, err := LoadConfig("../../config.example.yaml")
	if err != nil {
		t.Fatal(err)
	}
	k := routeKey{"responses", "general-response"}
	m := cfg.routeIndex[k]
	m.Reasoning = true
	m.StructuredOutput = true
	cfg.routeIndex[k] = m
	var calls atomic.Int32
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		var f object
		if err := json.NewDecoder(r.Body).Decode(&f); err != nil {
			t.Error(err)
			return
		}
		if !strings.Contains(string(f["input"]), "signed-fixture") || !strings.Contains(string(f["tools"]), `"image"`) || !strings.Contains(string(f["text"]), `"json_schema"`) {
			t.Error("lost inline data")
		}
		w.Header().Set("Content-Type", "application/json")
		if calls.Load() == 2 {
			w.Header().Set("Content-Encoding", "gzip")
		}
		io.WriteString(w, goodResponse)
	}))
	defer up.Close()
	cfg.Channels[0].BaseURL = up.URL
	t.Setenv("DEMO_GATEWAY_KEY", "service")
	t.Setenv("GATEWAY_ADMIN_READ_KEY", "admin")
	t.Setenv("OPENAI_UPSTREAM_KEY", "up")
	store := &captureStore{records: make(chan Record, 2)}
	app, err := NewServer(cfg, store, slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(app.Handler())
	defer ts.Close()
	g := gatewayFixture{app, store, ts.URL}
	body := `{"model":"general-response","previous_response_id":null,"include":["reasoning.encrypted_content"],"input":[{"type":"reasoning","id":"rs","summary":[],"encrypted_content":"signed-fixture"},{"type":"function_call","id":"fc","call_id":"c","name":"echo","arguments":"{}"},{"type":"function_call_output","call_id":"c","output":"ok"}],"tools":[{"type":"function","name":"echo","parameters":{"type":"object","properties":{"id":{"type":"string"},"image":{"type":"string"},"tools":{"type":"string"}}}}],"text":{"format":{"type":"json_schema","name":"x","schema":{"type":"object"}}}}`
	for _, status := range []int{200, 502} {
		s, _, _ := g.post(t, "/v1/responses", body)
		if s != status {
			t.Fatal(s, status)
		}
	}
}

func TestOAuthLateCredentialRejection(t *testing.T) {
	// Two token versions share the channel. A late denial belongs only to the old token.
	ch := &channelState{config: Channel{Protocol: "codex", Enabled: true}, slots: make(chan struct{}, 2)}
	epoch, _ := ch.acquire()
	call := generationCall{active: ch, epoch: epoch, started: time.Now(), credential: sha256.Sum256([]byte("old")), record: Record{Attempts: []Attempt{{Status: 401, ErrorType: "upstream_auth"}}}}
	call.finish(context.Background(), &downstream{}, context.Background())
	if !ch.rejectedCredential(sha256.Sum256([]byte("old"))) || ch.rejectedCredential(sha256.Sum256([]byte("new"))) || ch.disabled {
		t.Fatal("late rejection disabled the rotated credential")
	}
}

func TestMessagesCumulativeUsage(t *testing.T) {
	o := observer{messages: true}
	for _, s := range []string{
		`{"type":"message_start","message":{"model":"example","usage":{"input_tokens":4,"output_tokens":1,"cache_read_input_tokens":1,"cache_creation_input_tokens":0}}}`,
		`{"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}`,
		`{"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"hello"}}`,
		`{"type":"content_block_stop","index":0}`, `{"type":"message_delta","delta":{"stop_reason":"max_tokens"},"usage":{"output_tokens":3}}`,
		`{"type":"message_delta","delta":{},"usage":{"output_tokens":3}}`, `{"type":"message_stop"}`,
	} {
		o.event("", []byte(s))
	}
	if o.err != nil || o.outcome != "incomplete" || o.reason != "max_tokens" || o.firstOutput.IsZero() || *o.usage.Output != 3 || *o.usage.Input != 5 {
		t.Fatalf("%+v", o)
	}
}

func TestUniversalProtocolCancellation(t *testing.T) {
	for _, tc := range []struct{ path, body string }{{"/v1/chat/completions", `{"model":"general-chat","messages":[{"role":"user","content":"x"}]}`}, {"/v1/responses", `{"model":"general-response","input":"x"}`}, {"/v1/messages", `{"model":"claude-text","messages":[{"role":"user","content":"x"}],"max_tokens":8}`}} {
		t.Run(tc.path, func(t *testing.T) {
			cfg, err := LoadConfig("../../config.example.yaml")
			if err != nil {
				t.Fatal(err)
			}
			entered, exited := make(chan struct{}), make(chan struct{})
			up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				io.Copy(io.Discard, r.Body)
				close(entered)
				<-r.Context().Done()
				close(exited)
			}))
			defer up.Close()
			for i := range cfg.Channels {
				cfg.Channels[i].BaseURL = up.URL
			}
			t.Setenv("DEMO_GATEWAY_KEY", "s")
			t.Setenv("GATEWAY_ADMIN_READ_KEY", "o")
			t.Setenv("OPENAI_UPSTREAM_KEY", "a")
			t.Setenv("ANTHROPIC_UPSTREAM_KEY", "b")
			store := &captureStore{records: make(chan Record, 2)}
			app, err := NewServer(cfg, store, slog.Default())
			if err != nil {
				t.Fatal(err)
			}
			ts := httptest.NewServer(app.Handler())
			defer ts.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			req, _ := http.NewRequestWithContext(ctx, "POST", ts.URL+tc.path, strings.NewReader(tc.body))
			req.Header.Set("Authorization", "Bearer s")
			done := make(chan struct{})
			go func() {
				defer close(done)
				resp, _ := http.DefaultClient.Do(req)
				if resp != nil {
					resp.Body.Close()
				}
			}()
			select {
			case <-entered:
			case <-ctx.Done():
				t.Fatal("upstream did not receive request")
			}
			cancel()
			<-done
			select {
			case <-exited:
			case <-time.After(time.Second):
				t.Fatal("upstream did not see cancellation")
			}
			app.Drain()
			app.Wait()
			r := <-store.records
			if r.Outcome != "cancelled" || len(r.Attempts) != 1 || len(app.handlers)+len(app.slots) != 0 {
				t.Fatal(r)
			}
		})
	}
}

func TestApplicationsShareOnlyOwnCapacity(t *testing.T) {
	cfg, err := LoadConfig("../../config.example.yaml")
	if err != nil {
		t.Fatal(err)
	}
	cfg.Applications[0].Limits = AppLimits{2, 1, 10}
	b := cfg.Applications[0]
	b.ID = "other"
	cfg.Applications = append(cfg.Applications, b)
	key := cfg.GatewayKeys[0]
	key.ID, key.Env = "rotate", "ROTATE"
	cfg.GatewayKeys = append(cfg.GatewayKeys, key)
	key.ID, key.Env, key.App = "other-key", "OTHER", "other"
	cfg.GatewayKeys = append(cfg.GatewayKeys, key)
	t.Setenv("DEMO_GATEWAY_KEY", "s")
	t.Setenv("GATEWAY_ADMIN_READ_KEY", "o")
	t.Setenv("ROTATE", "rotate")
	t.Setenv("OTHER", "other")
	t.Setenv("OPENAI_UPSTREAM_KEY", "up")
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer up" {
			t.Error("wrong upstream credential")
		}
		var f object
		json.NewDecoder(r.Body).Decode(&f)
		if rawString(f["input"]) == "hold" {
			once.Do(func() { close(entered) })
			<-release
		}
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, goodResponse)
	}))
	defer up.Close()
	cfg.Channels[0].BaseURL = up.URL
	store := &captureStore{records: make(chan Record, 4)}
	app, err := NewServer(cfg, store, slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(app.Handler())
	defer ts.Close()
	defer close(release)
	send := func(key, input string) int {
		req, _ := http.NewRequest("POST", ts.URL+"/v1/responses", strings.NewReader(`{"model":"general-response","input":"`+input+`"}`))
		req.Header.Set("Authorization", "Bearer "+key)
		resp, e := http.DefaultClient.Do(req)
		if e != nil {
			return 0
		}
		io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		return resp.StatusCode
	}
	go send("s", "hold")
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("first call never entered")
	}
	if send("rotate", "next") != 429 || send("other", "next") != 200 {
		t.Fatal("application model concurrency leaked")
	}
	// One slow upload reserves the remaining handler for this application.
	conn, err := net.Dial("tcp", strings.TrimPrefix(ts.URL, "http://"))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	conn.SetDeadline(time.Now().Add(time.Second))
	fmt.Fprint(conn, "POST /v1/responses HTTP/1.1\r\nHost: local\r\nAuthorization: Bearer s\r\nContent-Length: 512\r\nExpect: 100-continue\r\n\r\n")
	response, err := http.ReadResponse(bufio.NewReader(conn), nil)
	if err != nil || response.StatusCode != 100 {
		t.Fatalf("slow upload %v %v", response, err)
	}
	if send("rotate", "next") != 429 || send("other", "next") != 200 {
		t.Fatal("application handler concurrency leaked")
	}
}

func TestExplicitOutputCapability(t *testing.T) {
	cfg, err := LoadConfig("../../config.example.yaml")
	if err != nil {
		t.Fatal(err)
	}
	route := routeKey{"responses", "general-response"}
	m := cfg.routeIndex[route]
	b := m.Bindings[m.Channels[0]]
	b.MaxOutputTokens = 2
	m.Bindings[b.Channel] = b
	t.Setenv("DEMO_GATEWAY_KEY", "service")
	t.Setenv("GATEWAY_ADMIN_READ_KEY", "ops")
	t.Setenv("OPENAI_UPSTREAM_KEY", "")
	store := &captureStore{records: make(chan Record, 2)}
	app, err := NewServer(cfg, store, slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(app.Handler())
	defer ts.Close()
	g := gatewayFixture{app, store, ts.URL}
	for raw, want := range map[string]int{`{"model":"general-response","input":"x","max_output_tokens":3}`: 400, `{"model":"general-response","input":"x","max_output_tokens":2}`: 503, `{"model":"general-response","input":"x","text":{"format":{"type":"unknown"}}}`: 400} {
		got, _, _ := g.post(t, "/v1/responses", raw)
		if got != want {
			t.Fatal(got, want)
		}
	}
}

func TestNativeHTTPObservation(t *testing.T) {
	cfg, err := LoadConfig("../../config.example.yaml")
	if err != nil {
		t.Fatal(err)
	}
	cfg.Limits.ObserverBytes = 128
	cfg.Limits.EventBytes = 1024
	cfg.Limits.ResponseBytes = 2048
	cfg.Limits.SSEBytes = 1500
	largeJSON := `{"status":"completed","output_text":"` + strings.Repeat("y", 300) + `"}`
	largeStream := "data: " + `{"type":"response.completed","response":{"status":"completed","output_text":"` + strings.Repeat("x", 400) + `"}}` + "\r\n\r\n"
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var f object
		json.NewDecoder(r.Body).Decode(&f)
		if rawString(f["input"]) == "json" {
			w.Header().Set("Content-Type", "application/json")
			io.WriteString(w, largeJSON)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		if rawString(f["input"]) == "large" {
			io.WriteString(w, largeStream)
			return
		}
		io.WriteString(w, ": ready\n\n")
		w.(http.Flusher).Flush()
		switch rawString(f["input"]) {
		case "event":
			io.WriteString(w, strings.Repeat("x", 1100)+"\n\n")
		case "total":
			for range 3 {
				io.WriteString(w, ":"+strings.Repeat("x", 600)+"\n\n")
			}
		case "truncated":
			io.WriteString(w, `data: {"type":"response.output_text.delta","delta":"hello"}`+"\n\n")
		}
	}))
	defer up.Close()
	cfg.Channels[0].BaseURL = up.URL
	t.Setenv("OPENAI_UPSTREAM_KEY", "up")
	t.Setenv("GATEWAY_ADMIN_READ_KEY", "ops")
	t.Setenv("DEMO_GATEWAY_KEY", "service")
	store := &captureStore{records: make(chan Record, 8)}
	app, err := NewServer(cfg, store, slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(app.Handler())
	defer ts.Close()
	g := gatewayFixture{app, store, ts.URL}
	for _, tc := range []struct{ mode, want, reason string }{{"json", largeJSON, ""}, {"large", largeStream, ""}, {"event", "", "event_too_large"}, {"total", "", "response_too_large"}, {"truncated", "", "interrupted"}} {
		req, _ := http.NewRequest("POST", ts.URL+"/v1/responses", strings.NewReader(fmt.Sprintf(`{"model":"general-response","input":"%s","stream":%t}`, tc.mode, tc.mode != "json")))
		req.Header.Set("Authorization", "Bearer service")
		resp, e := http.DefaultClient.Do(req)
		if e != nil {
			t.Fatal(e)
		}
		b, e := io.ReadAll(resp.Body)
		resp.Body.Close()
		r := g.record(t)
		if tc.reason == "" {
			if e != nil || string(b) != tc.want || r.Outcome != "unknown" || r.Attempts[0].Usage.Source != "unknown" {
				t.Fatal(tc.mode, r, e)
			}
		} else if e == nil || r.ErrorType != tc.reason || r.Outcome != "interrupted" || strings.Contains(string(b), `"error":`) {
			t.Fatal(tc.mode, r, e)
		}
	}
}

func TestSignedMessagesHistory(t *testing.T) {
	var fields object
	body := `{"model":"m","max_tokens":8,"messages":[{"role":"assistant","content":[{"type":"thinking","thinking":"thought","signature":"signed"},{"type":"tool_use","id":"c","name":"local","input":{"image":"business field"}}]},{"role":"user","content":[{"type":"tool_result","tool_use_id":"c","content":"done"}]}]}`
	if err := json.Unmarshal([]byte(body), &fields); err != nil {
		t.Fatal(err)
	}
	if err := validateMessages(fields, Model{Tools: true, Reasoning: true}); err != nil {
		t.Fatal(err)
	}
	if err := validateMessages(fields, Model{Tools: true}); err == nil {
		t.Fatal("undeclared thinking accepted")
	}
	if !strings.Contains(string(fields["messages"]), `"signature":"signed"`) {
		t.Fatal("lost signature")
	}
}
