package gateway

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"fmt"
	"net/http"
	"os"
	"slices"
	"strings"
	"time"
)

type appState struct {
	id              string
	limits          AppLimits
	used            int
	handlers, slots chan struct{}
}
type principal struct {
	app              *appState
	key              GatewayKey
	models           map[string]bool
	initialReadTotal map[string]time.Duration
	digest           [32]byte
}
type identityKey struct{}

func caller(r *http.Request) *principal {
	v, _ := r.Context().Value(identityKey{}).(*principal)
	return v
}

func (s *Server) loadKeys() error {
	cfg := s.cfg
	admin := cfg.Admin.ReadKeyEnv
	apps, keys := cfg.Applications, cfg.GatewayKeys
	if cfg.SchemaVersion != 2 {
		admin = "GATEWAY_READ_KEY"
		allowed := []string{}
		for alias := range cfg.Models {
			allowed = append(allowed, alias)
		}
		apps = []Application{{ID: "legacy", Models: allowed, Limits: AppLimits{cfg.Limits.MaxActiveHandlers, cfg.Limits.MaxInflight, cfg.Limits.RequestsPerMinute}}}
		enabled := true
		keys = []GatewayKey{{ID: "legacy-main", App: "legacy", Enabled: &enabled, Env: "GATEWAY_API_KEY", Scopes: []string{"inference:invoke"}}}
		if os.Getenv("GATEWAY_PREVIOUS_API_KEY") != "" {
			k := keys[0]
			k.ID = "legacy-previous"
			k.Env = "GATEWAY_PREVIOUS_API_KEY"
			keys = append(keys, k)
		}
	}
	read := os.Getenv(admin)
	if read == "" {
		return fmt.Errorf("missing admin secret %s", admin)
	}
	s.readDigest = sha256.Sum256([]byte(read))
	seen := map[[32]byte]bool{s.readDigest: true}
	states := map[string]*appState{}
	permissions := map[string][]string{}
	for _, a := range apps {
		states[a.ID] = &appState{id: a.ID, limits: a.Limits, handlers: make(chan struct{}, a.Limits.Handlers), slots: make(chan struct{}, a.Limits.Inflight)}
		permissions[a.ID] = a.Models
	}
	s.appStates = states
	for _, k := range keys {
		active := *k.Enabled && (k.Expires == nil || time.Now().Before(*k.Expires))
		secret := os.Getenv(k.Env)
		if secret == "" {
			if active {
				return fmt.Errorf("missing credential for gateway key %s", k.ID)
			}
			continue
		}
		digest := sha256.Sum256([]byte(secret))
		if seen[digest] {
			return fmt.Errorf("duplicate credential for key %s", k.ID)
		}
		seen[digest] = true
		if !active {
			continue
		}
		p := principal{app: states[k.App], key: k, digest: digest, models: map[string]bool{}}
		for _, alias := range permissions[k.App] {
			if k.Models == nil || slices.Contains(k.Models, alias) {
				p.models[alias] = true
			}
		}
		p.initialReadTotal = make(map[string]time.Duration)
		for route, model := range cfg.routeIndex {
			total := model.totalTimeout(cfg.Timeouts.Total)
			if previous := p.initialReadTotal[route.Protocol]; p.models[route.Alias] && (previous == 0 || total < previous) {
				p.initialReadTotal[route.Protocol] = total
			}
		}
		s.identities = append(s.identities, p)
	}
	for _, ch := range cfg.Channels {
		if seen[sha256.Sum256([]byte(os.Getenv(ch.APIKeyEnv)))] {
			return fmt.Errorf("channel %s must use a separate upstream secret", ch.ID)
		}
	}
	return nil
}

func (s *Server) auth(admin bool, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctrl := http.NewResponseController(w)
		key, bearer := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		valid := len(r.Header.Values("Authorization")) <= 1 && (r.Header.Get("Authorization") == "" || bearer)
		if r.URL.Path == "/v1/messages" {
			if alt := r.Header.Values("X-Api-Key"); len(alt) > 0 {
				valid = valid && len(alt) == 1 && (len(r.Header.Values("Authorization")) == 0 || bearer && key == alt[0])
				key = alt[0]
			}
		}
		digest := sha256.Sum256([]byte(key))
		var p *principal
		if admin {
			valid = valid && subtle.ConstantTimeCompare(digest[:], s.readDigest[:]) == 1
		} else {
			for i := range s.identities {
				candidate := &s.identities[i]
				if subtle.ConstantTimeCompare(digest[:], candidate.digest[:]) == 1 && (candidate.key.Expires == nil || time.Now().Before(*candidate.key.Expires)) {
					p = candidate
				}
			}
			valid = valid && p != nil
		}
		if !valid {
			s.unauthorized.Add(1)
			_ = ctrl.SetReadDeadline(time.Now())
			_ = ctrl.SetWriteDeadline(time.Now().Add(s.cfg.Timeouts.Write))
			w.Header().Set("Connection", "close")
			w.Header().Set("WWW-Authenticate", "Bearer")
			writeError(w, 401, "unauthorized", "invalid gateway credential")
			return
		}
		usage := strings.HasPrefix(r.URL.Path, "/gateway/")
		if p != nil {
			scope := "inference:invoke"
			if usage {
				scope = "usage:read"
			}
			if !slices.Contains(p.key.Scopes, scope) {
				writeError(w, 403, "permission_denied", "key lacks required scope")
				return
			}
			r = r.WithContext(context.WithValue(r.Context(), identityKey{}, p))
		}
		if admin || usage {
			select {
			case s.readers <- struct{}{}:
				defer func() { <-s.readers }()
			default:
				s.reject(w, r, "gateway_limit", 0)
				return
			}
		}
		if r.Method != "POST" {
			_ = ctrl.SetWriteDeadline(time.Now().Add(s.cfg.Timeouts.Write))
		}
		next.ServeHTTP(w, r)
	})
}
