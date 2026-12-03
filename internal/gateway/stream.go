package gateway

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"io"
)

var errStreamSize = errors.New("SSE response exceeds configured size")
var errEventSize = errors.New("SSE event exceeds configured size")

// eventStream checks complete SSE frames before signalling a clean end.
// Nonterminal frames retain their original wire representation.

type eventStream struct {
	source               *bufio.Reader
	observer             *observer
	pending              []byte
	terminalLimit        int
	totalLimit, received int64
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
			s.received += int64(len(line))
			if s.totalLimit > 0 && s.received > s.totalLimit {
				s.observer.err = errStreamSize
				return 0, errStreamSize
			}
			if len(frame)+len(line) > max(s.terminalLimit, s.observer.limit) {
				s.observer.err = errEventSize
				return 0, errEventSize
			}
			atLineStart := len(frame) == 0 || frame[len(frame)-1] == '\n'
			frame = append(frame, line...)
			if err == nil && (bytes.Equal(line, []byte("\n")) || bytes.Equal(line, []byte("\r\n"))) && atLineStart {
				s.pending = s.observe(frame)
				limit := s.observer.limit
				if s.terminalLimit > 0 && len(s.observer.final) > 0 {
					limit = s.terminalLimit
				}
				if len(frame) > limit {
					s.observer.err = errEventSize
				}
				if s.observer.err != nil {
					s.pending = nil
					return 0, s.observer.err
				}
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
	var name string
	for line := range bytes.SplitSeq(frame, []byte{'\n'}) {
		line = bytes.TrimSuffix(line, []byte{'\r'})
		if value, ok := bytes.CutPrefix(line, []byte("event:")); ok {
			name = string(bytes.TrimPrefix(value, []byte{' '}))
		}
		if value, ok := bytes.CutPrefix(line, []byte("data:")); ok {
			data = append(data, bytes.TrimPrefix(value, []byte{' '})...)
			data = append(data, '\n')
		}
	}
	eventType := s.observer.event(name, bytes.TrimSuffix(data, []byte{'\n'}))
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

// Native streams retain wire bytes. Only the bounded prefix of the current
// event is kept for observation, independent of the event and stream limits.
type nativeStream struct {
	source                   *bufio.Reader
	obs                      *observer
	eventLimit, observeLimit int
	remaining                int64
	size                     int
	frame, pending           []byte
	continued                bool
}

func (s *nativeStream) Read(p []byte) (int, error) {
	if len(s.pending) == 0 {
		if s.obs.outcome != "" {
			return 0, io.EOF
		}
		line, err := s.source.ReadSlice('\n')
		if err == io.EOF && len(line) == 0 {
			if s.size == 0 && s.obs.unobservedTerminal {
				s.obs.outcome = "unknown"
				return 0, io.EOF
			}
			return 0, io.ErrUnexpectedEOF
		}
		if err != nil && err != bufio.ErrBufferFull && err != io.EOF {
			return 0, err
		}
		s.size += len(line)
		s.remaining -= int64(len(line))
		if s.remaining < 0 {
			s.obs.err = errStreamSize
			return 0, errStreamSize
		}
		if s.size > s.eventLimit {
			s.obs.err = errEventSize
			return 0, errEventSize
		}
		end := !s.continued && (bytes.Equal(line, []byte("\n")) || bytes.Equal(line, []byte("\r\n")))
		s.continued = err == bufio.ErrBufferFull
		if s.size <= s.observeLimit {
			s.frame = append(s.frame, line...)
		} else {
			s.frame = nil
		}
		if end {
			if s.size <= s.observeLimit {
				(&eventStream{observer: s.obs}).observe(s.frame)
				if s.obs.err != nil {
					return 0, s.obs.err
				}
			} else {
				if s.obs.chat && s.obs.finishReason == "" {
					s.obs.toolsUnobserved = true
					s.obs.toolFragments = nil
				}
				s.obs.skippedEvent = true
				s.obs.unobservedTerminal = true
			}
			s.frame = s.frame[:0]
			s.size = 0
		}
		s.pending = line
	}
	n := copy(p, s.pending)
	s.pending = s.pending[n:]
	return n, nil
}
