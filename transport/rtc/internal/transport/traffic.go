package transport

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"
	"time"
)

var ErrTrafficPayloadTooLarge = errors.New("traffic payload exceeds max_payload_size")

type Shaper struct {
	maxPayloadSize int
	minDelay       time.Duration
	maxDelay       time.Duration
	mu             sync.Mutex
}

// returns a Shaper for cfg, or nil when no shaping was requested. features
// clamps MaxPayloadSize to whatever the transport can actually carry
func NewShaper(cfg TrafficConfig, features Features) *Shaper {
	if cfg.MaxPayloadSize > 0 && features.MaxPayloadSize > 0 && features.MaxPayloadSize < cfg.MaxPayloadSize {
		cfg.MaxPayloadSize = features.MaxPayloadSize
	}

	if cfg.MaxPayloadSize <= 0 && cfg.MinDelay <= 0 && cfg.MaxDelay <= 0 {
		return nil
	}

	return &Shaper{
		maxPayloadSize: cfg.MaxPayloadSize,
		minDelay:       cfg.MinDelay,
		maxDelay:       cfg.MaxDelay,
	}
}

// enforces the payload cap, waits out the pacing delay and then calls send
func (s *Shaper) Send(send func([]byte) error, data []byte) error {
	if s == nil {
		return send(data)
	}

	if s.maxPayloadSize > 0 && len(data) > s.maxPayloadSize {
		return fmt.Errorf("%w: size=%d max=%d", ErrTrafficPayloadTooLarge, len(data), s.maxPayloadSize)
	}

	s.pace()

	return send(data)
}

// waits out the pacing delay, one caller at a time, so two sends start at least
// a delay apart
func (s *Shaper) pace() {
	s.mu.Lock()
	defer s.mu.Unlock()

	if delay := s.nextDelay(); delay > 0 {
		time.Sleep(delay)
	}
}

// narrows f by the shaper's payload cap so upper layers size their frames
// against the effective limit
func (s *Shaper) Features(f Features) Features {
	if s == nil || s.maxPayloadSize <= 0 {
		return f
	}

	if f.MaxPayloadSize == 0 || s.maxPayloadSize < f.MaxPayloadSize {
		f.MaxPayloadSize = s.maxPayloadSize
	}

	return f
}

func (s *Shaper) nextDelay() time.Duration {
	if s.maxDelay <= s.minDelay {
		return s.minDelay
	}

	return s.minDelay + time.Duration(rand.Int64N(int64(s.maxDelay-s.minDelay)))
}
