package gateway

import (
	"fmt"
	"maps"
	"net/http"
	"runtime"
	"time"
)

func (s *Server) prometheus(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	fmt.Fprintf(w, "gateway_unauthorized_total %d\ngateway_preflight_rejected_total %d\n", s.unauthorized.Load(), s.invalidRequests.Load())
	var memory runtime.MemStats
	runtime.ReadMemStats(&memory)
	fmt.Fprintf(w, "gateway_heap_bytes %d\ngateway_goroutines %d\n", memory.HeapAlloc, runtime.NumGoroutine())
	fmt.Fprintf(w, "gateway_inflight %d\ngateway_rate_rejected_total %d\ngateway_usage_persist_failed_total %d\n", len(s.slots), s.rateRejected.Load(), s.persistFailures.Load())
	if s.storeStatus.Load() != "ok" {
		fmt.Fprintln(w, "gateway_statistics_degraded 1")
	} else {
		fmt.Fprintln(w, "gateway_statistics_degraded 0")
	}
	s.metricsMu.Lock()
	outcomes := maps.Clone(s.attemptOutcomes)
	latencies := maps.Clone(s.latencies)
	requests := maps.Clone(s.requests)
	metrics := make(map[string]metric, len(s.metrics))
	for k, m := range s.metrics {
		metrics[k] = *m
	}
	s.metricsMu.Unlock()
	fmt.Fprintf(w, "gateway_active_handlers %d\n", len(s.handlers))
	for alias, m := range latencies {
		fmt.Fprintf(w, "gateway_request_duration_seconds_sum{model=%q} %g\ngateway_request_duration_seconds_count{model=%q} %d\n", alias, m.duration, alias, m.calls)
		fmt.Fprintf(w, "gateway_request_first_output_seconds_sum{model=%q} %g\ngateway_request_first_output_seconds_count{model=%q} %d\n", alias, m.firstOutput, alias, m.outputs)
	}
	for labels, count := range outcomes {
		fmt.Fprintf(w, "gateway_attempt_outcomes_total{%s} %d\n", labels, count)
	}
	for labels, count := range requests {
		fmt.Fprintf(w, "gateway_requests_total{%s} %d\n", labels, count)
	}
	for labels, m := range metrics {
		for name, value := range map[string]uint64{"not_sent_total": m.notSent, "streams_terminal_total": m.transportComplete, "attempts_total": m.calls, "completed_total": m.completed, "streams_total": m.streams, "streams_completed_total": m.streamCompleted, "unknown_cost_total": m.unknownCost, "unknown_usage_total": m.unknown, "first_output_seconds_count": m.firstOutputCount} {
			fmt.Fprintf(w, "gateway_%s{%s} %d\n", name, labels, value)
		}
		fmt.Fprintf(w, "gateway_duration_seconds_sum{%s} %g\ngateway_duration_seconds_count{%s} %d\ngateway_first_output_seconds_sum{%s} %g\n", labels, m.duration, labels, m.calls, labels, m.firstOutput)
	}
	for id, ch := range s.channels {
		ch.mu.Lock()
		open := ch.disabled || !ch.config.Enabled || time.Now().Before(ch.until) || time.Now().Before(ch.rateUntil)
		ch.mu.Unlock()
		if !open {
			open = !ch.credentialAvailable()
		}
		enabled := 0
		if ch.config.Enabled {
			enabled = 1
		}
		fmt.Fprintf(w, "gateway_channel_enabled{channel=%q} %d\n", id, enabled)
		value := 0
		if open {
			value = 1
		}
		fmt.Fprintf(w, "gateway_channel_unavailable{channel=%q} %d\ngateway_channel_inflight{channel=%q} %d\n", id, value, id, len(ch.slots))
	}
}
