package gateway

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestConcurrentOAuthRefreshAndCancel(t *testing.T) {
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "credential")
	cred := Credentials{"old", "refresh", "account", time.Now().Add(-time.Hour)}
	if err := saveCredentials(path, cred); err != nil {
		t.Fatal(err)
	}
	entered, release := make(chan struct{}), make(chan struct{})
	var calls atomic.Int32
	mock := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) == 1 {
			close(entered)
		}
		<-release
		payload := base64.RawURLEncoding.EncodeToString([]byte(`{"https://api.openai.com/auth":{"chatgpt_account_id":"account"}}`))
		fmt.Fprintf(w, `{"access_token":"x.%s.x","refresh_token":"rotated","expires_in":3600}`, payload)
	}))
	defer mock.Close()
	target, _ := url.Parse(mock.URL)
	old := authClient
	authClient = &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		r = r.Clone(r.Context())
		r.URL.Scheme = target.Scheme
		r.URL.Host = target.Host
		return http.DefaultTransport.RoundTrip(r)
	})}
	defer func() { authClient = old }()
	ch := Channel{Protocol: "codex", CredentialFile: path}
	done := make(chan error, 2)
	get := func() {
		k, a, err := channelCredentials(context.Background(), ch)
		if err == nil && (k == "old" || a != "account") {
			err = fmt.Errorf("stale credentials")
		}
		done <- err
	}
	go get()
	<-entered
	go get()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, _, err := channelCredentials(ctx, ch); err != context.Canceled && !errors.Is(err, context.Canceled) {
		t.Error("lock waiter ignored cancellation", err)
	}
	close(release)
	for range 2 {
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
	st, err := os.Stat(path)
	if err != nil || st.Mode().Perm() != 0600 || calls.Load() != 1 {
		t.Fatal("refresh count or saved mode", calls.Load(), err)
	}
	link := filepath.Join(dir, "link")
	if err = os.Symlink(path, link); err != nil {
		t.Fatal(err)
	}
	if _, err = readCredentials(link); err == nil {
		t.Error("followed credential symlink")
	}
}
func TestRefreshRejectionAndRedirect(t *testing.T) {
	var calls atomic.Int32
	next := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { calls.Add(1) }))
	defer next.Close()
	mock := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/oauth/token":
			w.WriteHeader(401)
			fmt.Fprint(w, `{"error":"invalid_grant","message":"sensitive fixture"}`)
		default:
			http.Redirect(w, r, next.URL, 307)
		}
	}))
	defer mock.Close()
	dest, _ := url.Parse(mock.URL)
	client := *authClient
	client.Transport = roundTripFunc(func(r *http.Request) (*http.Response, error) {
		r = r.Clone(r.Context())
		r.URL.Scheme = dest.Scheme
		r.URL.Host = dest.Host
		return http.DefaultTransport.RoundTrip(r)
	})
	old := authClient
	authClient = &client
	defer func() { authClient = old }()
	_, _, err := authPost(context.Background(), "/oauth/token", "application/json", nil)
	if !errors.Is(err, errCredentialRejected) || strings.Contains(err.Error(), "sensitive fixture") {
		t.Fatal("unsafe rejection", err)
	}
	_, status, err := authPost(context.Background(), "/redirect", "application/json", nil)
	if err == nil || status != 307 || calls.Load() != 0 {
		t.Fatal("followed OAuth redirect", status, calls.Load())
	}
}

func TestRotatedCredentialSaveFailure(t *testing.T) {
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "cred.json")
	if err := saveCredentials(path, Credentials{"old", "old", "account", time.Now()}); err != nil {
		t.Fatal(err)
	}
	ch := Channel{Protocol: "codex", CredentialFile: path}
	var exchanges atomic.Int32
	entered, release := make(chan struct{}), make(chan struct{})
	old := authClient
	authClient = &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		if exchanges.Add(1) != 1 {
			return nil, errors.New("retried consumed credential")
		}
		close(entered)
		<-release
		// Force rename to fail after the provider accepted the refresh.
		if err := os.Rename(path, path+".old"); err != nil {
			return nil, err
		}
		if err := os.Mkdir(path, 0700); err != nil {
			return nil, err
		}
		claim := base64.RawURLEncoding.EncodeToString([]byte(`{"https://api.openai.com/auth":{"chatgpt_account_id":"new"}}`))
		body := fmt.Sprintf(`{"access_token":"x.%s.x","refresh_token":"fixture","expires_in":3600}`, claim)
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(body))}, nil
	})}
	defer func() { authClient = old }()
	errs := make(chan error, 2)
	refresh := func() {
		_, _, err := channelCredentials(context.Background(), ch)
		errs <- err
	}
	go refresh()
	<-entered
	go refresh()
	close(release)
	for range 2 {
		if err := <-errs; err == nil || !strings.Contains(err.Error(), "run gateway login") {
			t.Fatalf("unexpected result %v", err)
		}
	}
	// Bring the still-expired file back, just as after repairing the volume.
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(path+".old", path); err != nil {
		t.Fatal(err)
	}
	g := newFixture(t, "codex", []string{"http://127.0.0.1:1", "http://127.0.0.1:1"}, func(c *Config) {
		for i := range c.Channels {
			c.Channels[i].CredentialFile = path
		}
	})
	if g.app.ready() {
		t.Fatal("server restarted with a pending credential marked ready")
	}
	status, _, _ := g.post(t, "/v1/responses", basicRequest)
	if status != 503 || exchanges.Load() != 1 || len(g.record(t).Attempts) != 0 {
		t.Fatal("shared credentials allowed another exchange or model attempt", status, exchanges.Load())
	}
	healthy := filepath.Join(dir, "other.json")
	if err := saveCredentials(healthy, Credentials{"other", "other", "other-account", time.Now().Add(time.Hour)}); err != nil {
		t.Fatal(err)
	}
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("chatgpt-account-id") != "other-account" {
			t.Error("selected the wrong credential")
		}
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, "data: "+`{"type":"response.completed","response":{"status":"completed","output":[]}}`+"\n\n")
	}))
	defer up.Close()
	fallback := newFixture(t, "codex", []string{"http://127.0.0.1:1", up.URL}, func(c *Config) {
		c.Channels[0].CredentialFile = path
		c.Channels[1].CredentialFile = healthy
	})
	status, _, _ = fallback.post(t, "/v1/responses", basicRequest)
	record := fallback.record(t)
	if status != 200 || len(record.Attempts) != 1 || record.Attempts[0].Channel != "ch1" || exchanges.Load() != 1 {
		t.Fatalf("healthy fallback unavailable: %d %+v", status, record)
	}
	// Login replaces the expired token and clears the durable marker.
	authClient = &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		var body string
		switch r.URL.Path {
		case "/api/accounts/deviceauth/usercode":
			body = `{"device_auth_id":"device","user_code":"fixture","interval":1}`
		case "/api/accounts/deviceauth/token":
			body = `{"authorization_code":"test-code","code_verifier":"verifier"}`
		case "/oauth/token":
			claim := base64.RawURLEncoding.EncodeToString([]byte(`{"https://api.openai.com/auth":{"chatgpt_account_id":"account"}}`))
			body = fmt.Sprintf(`{"access_token":"x.%s.x","refresh_token":"fresh","expires_in":3600}`, claim)
		default:
			return nil, fmt.Errorf("unexpected login path %s", r.URL.Path)
		}
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(body))}, nil
	})}
	if err := Login(context.Background(), path, io.Discard); err != nil {
		t.Fatal(err)
	}
	key, account, err := channelCredentials(context.Background(), ch)
	if err != nil || key == "old" || account != "account" || !g.app.ready() {
		t.Fatal("login did not recover the channel", err)
	}
}

func TestUnusableRefreshResponseKeepsMarker(t *testing.T) {
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "cred.json")
	if err := saveCredentials(path, Credentials{"old", "expired", "acct", time.Now()}); err != nil {
		t.Fatal(err)
	}
	old := authClient
	defer func() { authClient = old }()
	hits := 0
	authClient = &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		hits++
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader("{}"))}, nil
	})}
	ch := Channel{Protocol: "codex", CredentialFile: path}
	_, _, err := channelCredentials(context.Background(), ch)
	if !errors.Is(err, errTokenResultLost) {
		t.Fatalf("lost provider result: %v", err)
	}
	_, _, err = channelCredentials(context.Background(), ch)
	if err == nil || hits != 1 || !refreshBlocked(path) {
		t.Fatalf("retried unusable result: %d %v", hits, err)
	}
}
