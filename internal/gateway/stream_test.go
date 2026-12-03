package gateway

import (
	"bufio"
	"errors"
	"io"
	"strings"
	"testing"
)

func TestStreamTermination(t *testing.T) {
	for _, tc := range []struct {
		name, wire, outcome string
		broken              bool
	}{
		{"missing_finish", "data: [DONE]\n\n", "", true},
		{"truncated", "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"hello\"}}]}\n\n", "", true},
		{"complete", ": ping\r\n\r\ndata: {\"choices\":[\r\ndata: {\"index\":0,\"finish_reason\":\"stop\"}]}\r\n\r\ndata: [DONE]\n\n", "completed", false},
		{"usage_after_finish", "data: {\"choices\":[{\"index\":0,\"finish_reason\":\"tool_calls\"}]}\n\ndata: {\"choices\":[],\"usage\":{\"prompt_tokens\":4,\"completion_tokens\":2}}\n\ndata: [DONE]\n\n", "", true},
		{"named_error", "event: error\ndata: {\"message\":\"failure\"}\n\ndata: [DONE]\n\n", "failed", false},
		{"provider_error", "data: {\"error\":{\"code\":\"busy\"}}\n\ndata: [DONE]\n\n", "failed", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			o := &observer{chat: true, limit: 4096}
			data, err := io.ReadAll(&eventStream{source: bufio.NewReaderSize(strings.NewReader(tc.wire), 16), observer: o})
			if tc.name == "usage_after_finish" && (o.usage.Input == nil || *o.usage.Input != 4 || o.usage.Output == nil || *o.usage.Output != 2) {
				t.Fatal("missing trailing usage chunk", o.usage)
			}
			if errors.Is(err, io.ErrUnexpectedEOF) != tc.broken || o.outcome != tc.outcome || (tc.broken || tc.outcome == "failed") && strings.Contains(string(data), "[DONE]") {
				t.Fatalf("outcome=%q err=%v body=%q", o.outcome, err, data)
			}
		})
	}
}

func TestCodexTerminalAndSize(t *testing.T) {
	for _, tc := range []struct {
		name, frame, outcome string
		large                bool
	}{
		{"done", `{"type":"response.done","sequence_number":7,"response":{"status":"completed","output":[]}}`, "completed", false},
		{"large_terminal", `{"type":"response.done","sequence_number":7,"response":{"status":"incomplete","incomplete_details":{"reason":"max_output_tokens"},"output":[{"text":"` + strings.Repeat("x", 128) + `"}]}}`, "incomplete", false},
		{"large_delta", `{"type":"response.output_text.delta","delta":"` + strings.Repeat("x", 128) + `"}`, "", true},
		{"over_hard_limit", strings.Repeat("x", 1024), "", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			o := &observer{codex: true, limit: 110}
			wire := "id: 3\nevent: response.done\ndata: " + tc.frame + "\n\n"
			b, err := io.ReadAll(&eventStream{source: bufio.NewReaderSize(strings.NewReader(wire), 16), observer: o, terminalLimit: 512})
			if tc.large {
				if !errors.Is(err, errEventSize) || len(b) != 0 {
					t.Fatalf("size err=%v bytes=%d", err, len(b))
				}
				return
			}
			if err != nil || o.outcome != tc.outcome || !strings.Contains(string(b), "event: response."+tc.outcome) || !strings.Contains(string(b), `"sequence_number":7`) || !strings.Contains(string(b), "id: 3") {
				t.Fatalf("terminal %s %s %v", o.outcome, b, err)
			}
		})
	}
}
