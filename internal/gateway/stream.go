package gateway

import (
	"bufio"
	"bytes"
	"encoding/json"
	"io"
)

// eventStream checks complete SSE frames before signalling a clean end.
// Nonterminal frames retain their original wire representation.
type eventStream struct {
	source        *bufio.Reader
	observer      *observer
	pending       []byte
	oversized     bool
	continuedLine bool
}

func (s *eventStream) Read(p []byte) (int, error) {
	for len(s.pending) == 0 {
		if s.observer.outcome != "" {
			return 0, io.EOF
		}
		var frame []byte
		for {
			line, err := s.source.ReadSlice('\n')
			if err == io.EOF {
				return 0, io.ErrUnexpectedEOF
			}
			if err != nil && err != bufio.ErrBufferFull {
				return 0, err
			}
			blank := !s.continuedLine && (bytes.Equal(line, []byte("\n")) || bytes.Equal(line, []byte("\r\n")))
			s.continuedLine = err == bufio.ErrBufferFull
			frame = append(frame, line...)
			if s.oversized || len(frame) > s.observer.limit {
				// Forward oversized events without buffering their entire payload.
				s.oversized = !blank
				s.pending = frame
				break
			}
			if blank {
				s.pending = s.observe(frame)
				break
			}
		}
	}
	n := copy(p, s.pending)
	s.pending = s.pending[n:]
	return n, nil
}

func (s *eventStream) observe(frame []byte) []byte {
	var data []byte
	for line := range bytes.SplitSeq(frame, []byte{'\n'}) {
		line = bytes.TrimSuffix(line, []byte{'\r'})
		if value, ok := bytes.CutPrefix(line, []byte("data:")); ok {
			data = append(data, bytes.TrimPrefix(value, []byte{' '})...)
			data = append(data, '\n')
		}
	}
	eventType := s.observer.event(bytes.TrimSuffix(data, []byte{'\n'}))
	if eventType == "" {
		return frame
	}

	// Preserve sequence_number and other fields of the provider's envelope.
	var event map[string]json.RawMessage
	_ = json.Unmarshal(data, &event) // event() already decoded this object.
	event["type"], _ = json.Marshal(eventType)
	event["response"] = s.observer.final
	normalized, _ := json.Marshal(event)
	var out []byte
	for line := range bytes.SplitSeq(frame, []byte{'\n'}) {
		line = bytes.TrimSuffix(line, []byte{'\r'})
		if len(line) > 0 && !bytes.HasPrefix(line, []byte("data:")) && !bytes.HasPrefix(line, []byte("event:")) {
			out = append(out, line...)
			out = append(out, '\n')
		}
	}
	out = append(out, "event: "...)
	out = append(out, eventType...)
	out = append(out, "\ndata: "...)
	out = append(out, normalized...)
	return append(out, '\n', '\n')
}
