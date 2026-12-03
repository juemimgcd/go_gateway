package gateway

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptrace"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"
)

const authOrigin = "https://auth.openai.com"
const clientID = "app_EMoamEEZ73f0CkXaXp7hrann"

// Credentials belong to the gateway; Theta's auth.json is never modified.
type Credentials struct {
	Access    string    `json:"access"`
	Refresh   string    `json:"refresh"`
	AccountID string    `json:"account_id"`
	Expires   time.Time `json:"expires"`
}

var authClient = &http.Client{
	Timeout:       30 * time.Second,
	CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
}

// A writable/shared directory allows another user to substitute the lock or token file.
func privateDirectory(path string) error {
	st, err := os.Lstat(filepath.Dir(path))
	if err != nil {
		return err
	}
	if !st.IsDir() || st.Mode().Perm()&0077 != 0 || st.Sys().(*syscall.Stat_t).Uid != uint32(os.Geteuid()) {
		return errors.New("OAuth directory must be owner-only and owned by the gateway user")
	}
	return nil
}
func privateFile(path string, flags int) (*os.File, error) {
	f, err := os.OpenFile(path, flags|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0600)
	if err != nil {
		return nil, err
	}
	st, err := f.Stat()
	if err != nil {
		f.Close()
		return nil, err
	}
	if !st.Mode().IsRegular() || st.Mode().Perm()&0077 != 0 || st.Sys().(*syscall.Stat_t).Uid != uint32(os.Geteuid()) {
		f.Close()
		return nil, errors.New("OAuth file must be owner-only, regular and owned by the gateway user")
	}
	return f, nil
}

// Login and refresh share an OS lock: rotating a refresh token concurrently can
// invalidate the newly saved credentials. The kernel releases the lock on exit.
func credentialLock(ctx context.Context, path string) (*os.File, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		return nil, err
	}
	if err := privateDirectory(path); err != nil {
		return nil, err
	}
	f, err := privateFile(path+".lock", os.O_CREATE|os.O_RDWR)
	if err != nil {
		return nil, err
	}
	for {
		err = syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
		if err == nil {
			return f, nil
		}
		if !errors.Is(err, syscall.EWOULDBLOCK) {
			f.Close()
			return nil, err
		}
		select {
		case <-ctx.Done():
			f.Close()
			return nil, ctx.Err()
		case <-time.After(100 * time.Millisecond):
		}
	}
}

// A byte in the lock file records an exchange whose result has not been saved.
// Probes take a shared lock so an ordinary refresh in progress stays available.
func refreshBlocked(path string) bool {
	f, err := privateFile(path+".lock", os.O_RDONLY)
	if err != nil {
		return !errors.Is(err, os.ErrNotExist)
	}
	defer f.Close()
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_SH|syscall.LOCK_NB); err != nil {
		return !errors.Is(err, syscall.EWOULDBLOCK)
	}
	st, err := f.Stat()
	return err != nil || st.Size() != 0
}

func clearRefreshMarker(lock *os.File) error {
	if err := lock.Truncate(0); err != nil {
		return err
	}
	return lock.Sync()
}

func readCredentials(path string) (Credentials, error) {
	var c Credentials
	if err := privateDirectory(path); err != nil {
		return c, err
	}
	f, err := privateFile(path, os.O_RDONLY)
	if err != nil {
		return c, err
	}
	defer f.Close()
	b, err := io.ReadAll(io.LimitReader(f, (1<<20)+1))
	if len(b) > 1<<20 {
		return c, errors.New("OAuth file exceeds 1 MiB")
	}
	if err != nil {
		return c, fmt.Errorf("read OAuth credentials; run gateway login: %w", err)
	}
	if err := json.Unmarshal(b, &c); err != nil {
		return c, fmt.Errorf("decode OAuth credentials: %w", err)
	}
	if c.Access == "" || c.Refresh == "" || c.AccountID == "" || c.Expires.IsZero() {
		return c, fmt.Errorf("incomplete OAuth credentials; run gateway login")
	}
	return c, nil
}

func saveCredentials(path string, c Credentials) error {
	b, err := json.Marshal(c)
	if err != nil {
		return err
	}
	f, err := os.CreateTemp(filepath.Dir(path), ".oauth-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	if _, err := f.Write(b); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Rename(f.Name(), path); err != nil {
		return err
	}
	return syncDirectory(path)
}

func syncDirectory(path string) error {
	dir, err := os.Open(filepath.Dir(path))
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.Sync()
}

// OAuth responses may contain credentials, so errors retain status, provider
// error code and request ID, but never log the raw response body.
var errCredentialRejected = errors.New("OAuth credential rejected")

func authPost(ctx context.Context, path, contentType string, body []byte) ([]byte, int, error) {
	r, err := http.NewRequestWithContext(ctx, "POST", authOrigin+path, bytes.NewReader(body))
	if err != nil {
		return nil, 0, err
	}
	r.Header.Set("Content-Type", contentType)
	r.GetBody = nil
	resp, err := authClient.Do(r)
	if err != nil {
		return nil, 0, fmt.Errorf("OAuth %s: %w", path, err)
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(io.LimitReader(resp.Body, (1<<20)+1))
	if err != nil {
		return nil, resp.StatusCode, err
	}
	if len(b) > 1<<20 {
		return nil, resp.StatusCode, fmt.Errorf("OAuth response exceeds 1 MiB")
	}
	if resp.StatusCode >= 400 {
		var data struct {
			Error json.RawMessage `json:"error"`
		}
		_ = json.Unmarshal(b, &data)
		var code string
		if json.Unmarshal(data.Error, &code) != nil {
			var detail struct {
				Code string `json:"code"`
			}
			_ = json.Unmarshal(data.Error, &detail)
			code = detail.Code
		}
		if path == "/api/accounts/deviceauth/token" && (code == "deviceauth_authorization_pending" || code == "slow_down") {
			return []byte(code), resp.StatusCode, nil
		}
		if path == "/api/accounts/deviceauth/token" && (resp.StatusCode == 403 || resp.StatusCode == 404) {
			return []byte("pending"), resp.StatusCode, nil
		}
		err := fmt.Errorf("OAuth %s: HTTP %d code=%q request_id=%q", path, resp.StatusCode, code, resp.Header.Get("x-request-id"))
		if path == "/oauth/token" && (resp.StatusCode == 400 || resp.StatusCode == 401 || resp.StatusCode == 403) {
			switch code {
			case "invalid_grant", "invalid_client", "unauthorized_client", "refresh_token_reused", "refresh_token_expired", "refresh_token_invalidated":
				err = fmt.Errorf("%w: %w", errCredentialRejected, err)
			}
		}
		return nil, resp.StatusCode, err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, resp.StatusCode, fmt.Errorf("OAuth %s: unexpected HTTP %d", path, resp.StatusCode)
	}
	return b, resp.StatusCode, nil
}

func exchangeToken(ctx context.Context, form url.Values) (Credentials, error) {
	if err := ctx.Err(); err != nil {
		return Credentials{}, err
	}
	var connection connectionEvidence
	ctx = httptrace.WithClientTrace(ctx, connection.trace())
	form.Set("client_id", clientID)
	b, status, err := authPost(ctx, "/oauth/token", "application/x-www-form-urlencoded", []byte(form.Encode()))
	var c Credentials
	if err == nil {
		c, err = decodeToken(b)
	}
	if err != nil {
		beforeSend := status == 0 && connection.notSent(err)
		// A lost reply or a server error can follow a committed token rotation.
		rejected := status == 400 || status == 401 || status == 403 || status == 429
		if !beforeSend && !rejected {
			return c, fmt.Errorf("%w: %w", errTokenResultLost, err)
		}
	}
	return c, err
}

var errTokenResultLost = errors.New("OAuth exchange result unknown or unusable; run gateway login")

func decodeToken(b []byte) (Credentials, error) {
	var token struct {
		Access  string `json:"access_token"`
		Refresh string `json:"refresh_token"`
		Expires int64  `json:"expires_in"`
	}
	if err := json.Unmarshal(b, &token); err != nil {
		return Credentials{}, fmt.Errorf("decode OAuth token: %w", err)
	}
	if token.Access == "" || token.Refresh == "" || token.Expires <= 0 || token.Expires > 365*24*3600 {
		return Credentials{}, fmt.Errorf("OAuth token response has missing or invalid fields")
	}
	parts := strings.Split(token.Access, ".")
	if len(parts) != 3 {
		return Credentials{}, fmt.Errorf("OAuth access token has no JWT account claim")
	}
	payload, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return Credentials{}, fmt.Errorf("decode OAuth account claim: %w", err)
	}
	var claims struct {
		Auth struct {
			AccountID string `json:"chatgpt_account_id"`
		} `json:"https://api.openai.com/auth"`
	}
	if err := json.Unmarshal(payload, &claims); err != nil {
		return Credentials{}, fmt.Errorf("decode OAuth account claim: %w", err)
	}
	if claims.Auth.AccountID == "" {
		return Credentials{}, fmt.Errorf("OAuth account ID missing")
	}
	return Credentials{token.Access, token.Refresh, claims.Auth.AccountID, time.Now().Add(time.Duration(token.Expires) * time.Second)}, nil
}

func Login(ctx context.Context, path string, out io.Writer) error {
	ctx, cancel := context.WithTimeout(ctx, 15*time.Minute)
	defer cancel()
	b, _, err := authPost(ctx, "/api/accounts/deviceauth/usercode", "application/json", []byte(`{"client_id":"`+clientID+`"}`))
	if err != nil {
		return err
	}
	var device struct {
		ID       string          `json:"device_auth_id"`
		Code     string          `json:"user_code"`
		Interval json.RawMessage `json:"interval"`
	}
	if err := json.Unmarshal(b, &device); err != nil {
		return fmt.Errorf("decode device authorization: %w", err)
	}
	seconds, err := strconv.Atoi(strings.Trim(string(device.Interval), `"`))
	if err != nil || seconds < 0 || seconds > 900 || device.ID == "" || device.Code == "" {
		return fmt.Errorf("invalid device authorization response")
	}
	interval := time.Duration(max(1, seconds)) * time.Second
	fmt.Fprintf(out, "Open %s/codex/device and enter code: %s\nWaiting for authorization (Ctrl-C cancels)...\n", authOrigin, device.Code)
	body, err := json.Marshal(map[string]string{"device_auth_id": device.ID, "user_code": device.Code})
	if err != nil {
		return err
	}
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(interval):
		}
		b, status, err := authPost(ctx, "/api/accounts/deviceauth/token", "application/json", body)
		if err != nil {
			return err
		}
		if status != 200 {
			if string(b) == "slow_down" {
				interval += 5 * time.Second
			}
			continue
		}
		var grant struct {
			Code     string `json:"authorization_code"`
			Verifier string `json:"code_verifier"`
		}
		if err := json.Unmarshal(b, &grant); err != nil {
			return fmt.Errorf("decode device grant: %w", err)
		}
		if grant.Code == "" || grant.Verifier == "" {
			return fmt.Errorf("device grant is missing authorization code or verifier")
		}
		lock, err := credentialLock(ctx, path)
		if err != nil {
			return fmt.Errorf("lock OAuth credentials: %w", err)
		}
		defer lock.Close()
		c, err := exchangeToken(ctx, url.Values{"grant_type": {"authorization_code"}, "code": {grant.Code}, "code_verifier": {grant.Verifier}, "redirect_uri": {authOrigin + "/deviceauth/callback"}})
		if err != nil {
			return err
		}
		if err := saveCredentials(path, c); err != nil {
			return fmt.Errorf("save OAuth credentials: %w", err)
		}
		if err := clearRefreshMarker(lock); err != nil {
			return fmt.Errorf("clear OAuth refresh marker: %w", err)
		}
		fmt.Fprintln(out, "Login saved. Credentials are private to this gateway.")
		return nil
	}
}

func channelCredentials(ctx context.Context, ch Channel) (string, string, error) {
	cred, err := loadChannelCredentials(ctx, ch)
	return cred.Access, cred.AccountID, err
}

func loadChannelCredentials(ctx context.Context, ch Channel) (Credentials, error) {
	if ch.Protocol != "codex" {
		key := os.Getenv(ch.APIKeyEnv)
		if key == "" {
			return Credentials{}, fmt.Errorf("missing environment variable %s", ch.APIKeyEnv)
		}
		return Credentials{Access: key}, nil
	}
	lock, err := credentialLock(ctx, ch.CredentialFile)
	if err != nil {
		return Credentials{}, fmt.Errorf("lock OAuth credentials: %w", err)
	}
	defer lock.Close()
	st, err := lock.Stat()
	if err != nil {
		return Credentials{}, err
	}
	if st.Size() != 0 {
		return Credentials{}, errors.New("previous OAuth refresh was not committed; run gateway login")
	}
	c, err := readCredentials(ch.CredentialFile)
	if err != nil {
		return Credentials{}, err
	}
	if time.Until(c.Expires) < time.Minute {
		if err := ctx.Err(); err != nil {
			return Credentials{}, err
		}
		// Persist the marker before consuming the token, while there is still
		// space to record that retrying the old credential may be unsafe.
		if _, err := lock.WriteAt([]byte{1}, 0); err != nil {
			return Credentials{}, errors.Join(fmt.Errorf("mark OAuth refresh: %w", err), clearRefreshMarker(lock))
		}
		if err := lock.Sync(); err != nil {
			return Credentials{}, errors.Join(fmt.Errorf("sync OAuth refresh marker: %w", err), clearRefreshMarker(lock))
		}
		if err := syncDirectory(ch.CredentialFile); err != nil {
			return Credentials{}, errors.Join(fmt.Errorf("sync OAuth lock directory: %w", err), clearRefreshMarker(lock))
		}
		c, err = exchangeToken(ctx, url.Values{"grant_type": {"refresh_token"}, "refresh_token": {c.Refresh}})
		if err != nil {
			if !errors.Is(err, errTokenResultLost) && !errors.Is(err, errCredentialRejected) {
				err = errors.Join(err, clearRefreshMarker(lock))
			}
			return Credentials{}, fmt.Errorf("refresh OAuth credentials: %w", err)
		}
		if err := saveCredentials(ch.CredentialFile, c); err != nil {
			return Credentials{}, fmt.Errorf("refresh accepted but new credentials could not be saved; run gateway login: %w", err)
		}
		if err := clearRefreshMarker(lock); err != nil {
			return Credentials{}, fmt.Errorf("clear OAuth refresh marker: %w", err)
		}
	}
	return c, nil
}
