package gateway

import (
	"crypto/sha256"
	"os"
	"sync"
	"time"
)

type channelState struct {
	rejected   map[[32]byte]time.Time
	policy     BreakerPolicy
	config     Channel
	slots      chan struct{}
	mu         sync.Mutex
	failures   int
	until      time.Time
	rateUntil  time.Time
	generation uint64
	probe      bool
	disabled   bool
}

func (c *channelState) unavailableLocked() bool {
	now := time.Now()
	return c.disabled || !c.config.Enabled || c.probe || now.Before(c.until) || now.Before(c.rateUntil)
}

func (c *channelState) ready() bool {
	c.mu.Lock()
	unavailable := c.unavailableLocked()
	c.mu.Unlock()
	return !unavailable && c.credentialAvailable()
}

// The generation identifies the circuit state that admitted a request.
func (c *channelState) acquire() (uint64, string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.unavailableLocked() {
		return 0, "channel_unavailable"
	}
	select {
	case c.slots <- struct{}{}:
		c.probe = !c.until.IsZero()
		return c.generation, ""
	default:
		return 0, "channel_capacity"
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
		if generation == c.generation || until.After(c.rateUntil) {
			if until.After(c.rateUntil) {
				c.rateUntil = until
			}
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
	case "connect", "upstream_network", "upstream_server", "upstream_response_failed", "upstream_idle", "upstream_connect_or_write_timeout", "response_headers_timeout", "upstream_protocol", "event_too_large", "response_too_large", "interrupted":
		c.failures++
		threshold, period := c.policy.Failures, c.policy.Open
		if threshold == 0 {
			threshold, period = 3, 30*time.Second
		}
		if c.failures >= threshold || probe {
			c.until = time.Now().Add(period)
			c.generation++
		}
	case "":
		c.failures = 0
		c.until = time.Time{}
		if probe {
			c.generation++
		}
	}
}

func (c *channelState) rejectedCredential(digest [32]byte) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	_, rejected := c.rejected[digest]
	return rejected
}

func (c *channelState) rejectCredential(digest [32]byte, expires time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	now := time.Now()
	for key, end := range c.rejected {
		if !end.IsZero() && !end.After(now) {
			delete(c.rejected, key)
		}
	}
	if c.rejected == nil {
		c.rejected = make(map[[32]byte]time.Time)
	}
	c.rejected[digest] = expires
}
func (c *channelState) credentialAvailable() bool {
	if c.config.Protocol != "codex" {
		return os.Getenv(c.config.APIKeyEnv) != ""
	}
	cred, err := readCredentials(c.config.CredentialFile)
	return err == nil && !refreshBlocked(c.config.CredentialFile) && (!c.rejectedCredential(sha256.Sum256([]byte(cred.Access))) || time.Until(cred.Expires) < time.Minute)
}
