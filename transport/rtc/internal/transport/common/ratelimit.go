package common

import (
	"math"
	"sync"
	"time"
)

// a byte token bucket in front of one video track
type PublishLimiter struct {
	mu     sync.Mutex
	rate   float64 // bytes a second
	burst  float64 // bytes the bucket holds
	tokens float64
	last   time.Time
	// reads the clock; only tests replace it
	now func() time.Time
}

// returns a limiter that passes bytesPerSec with a burst of burst bytes, or nil
// when bytesPerSec is not positive
func NewPublishLimiter(bytesPerSec, burst int) *PublishLimiter {
	if bytesPerSec <= 0 {
		return nil
	}
	if minBurst := bytesPerSec / 10; burst < minBurst {
		burst = minBurst
	}
	if burst <= 0 {
		burst = bytesPerSec
	}
	l := &PublishLimiter{
		rate:   float64(bytesPerSec),
		burst:  float64(burst),
		tokens: float64(burst),
		now:    time.Now,
	}
	l.last = l.now()
	return l
}

// reports whether n bytes fit in the bucket now
func (l *PublishLimiter) Ready(n int) bool {
	if l == nil {
		return true
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.refill()
	want := float64(n)
	if want > l.burst {
		want = l.burst
	}
	return l.tokens >= want
}

// takes n bytes out of the bucket whether they fit or not
func (l *PublishLimiter) Charge(n int) {
	if l == nil {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.refill()
	l.tokens -= float64(n)
}

func (l *PublishLimiter) refill() {
	now := l.now()
	elapsed := now.Sub(l.last)
	if elapsed <= 0 {
		return
	}
	l.last = now
	l.tokens = math.Min(l.tokens+l.rate*elapsed.Seconds(), l.burst)
}
