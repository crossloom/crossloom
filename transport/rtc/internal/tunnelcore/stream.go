package tunnelcore

import (
	"errors"
	"io"
	"sync"
	"sync/atomic"
	"time"

	"github.com/crossloom/crossloom/transport/rtc/internal/mux"
)

// how long a stream may stay silent after the peer has ended its side. on the
// wire a peer that half-closed looks like one that is gone
const HalfOpenGrace = 60 * time.Second

// closes itself when it is half open and nothing is written to it
type Stream struct {
	*mux.Stream
	written atomic.Uint64

	mu     sync.Mutex
	seen   uint64
	timer  *time.Timer
	closed bool
}

func NewStream(s *mux.Stream) *Stream { return &Stream{Stream: s} }

func (s *Stream) Read(p []byte) (int, error) {
	n, err := s.Stream.Read(p)
	if errors.Is(err, io.EOF) {
		s.mu.Lock()
		if s.timer == nil && !s.closed {
			s.seen = s.written.Load()
			s.timer = time.AfterFunc(HalfOpenGrace, s.check)
		}
		s.mu.Unlock()
	}
	return n, err
}

func (s *Stream) check() {
	s.mu.Lock()
	n := s.written.Load()
	silent := n == s.seen
	s.seen = n
	if !silent && !s.closed {
		s.timer.Reset(HalfOpenGrace)
	}
	s.mu.Unlock()
	if silent {
		_ = s.Close()
	}
}

// in parts, so that a long write counts as it goes
func (s *Stream) Write(p []byte) (int, error) {
	total := 0
	for len(p) > 0 {
		n, err := s.Stream.Write(p[:min(len(p), 32<<10)])
		s.written.Add(uint64(n))
		total += n
		if err != nil {
			return total, err
		}
		p = p[n:]
	}
	return total, nil
}

func (s *Stream) Close() error {
	s.mu.Lock()
	s.closed = true
	if s.timer != nil {
		s.timer.Stop()
	}
	s.mu.Unlock()
	return s.Stream.Close()
}
