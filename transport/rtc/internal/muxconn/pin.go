// per-peer key pinning for multi-key rooms
package muxconn

import (
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/crossloom/crossloom/transport/rtc/internal/crypto"
)

// the key ring peers pair under, which a server replaces in place when its key
// file is reloaded
type RingSource struct {
	mu   sync.RWMutex
	ring *crypto.KeyRing
}

// builds a source whose current ring is ring
func NewRingSource(ring *crypto.KeyRing) *RingSource {
	return &RingSource{ring: ring}
}

func (s *RingSource) Ring() *crypto.KeyRing {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.ring
}

// makes next the current ring and returns the ring it replaced
func (s *RingSource) Swap(next *crypto.KeyRing) *crypto.KeyRing {
	s.mu.Lock()
	defer s.mu.Unlock()
	prev := s.ring
	s.ring = next
	return prev
}

// the shared pairing state for one peer (or one single-link session generation)
type PinGroup struct {
	src     *RingSource
	pinned  atomic.Pointer[crypto.RingEntry]
	pinOnce sync.Once
	pinCh   chan struct{}
	// the session the group's handshake agreed on (session.go)
	agreed agreement

	// guards the trial-open bucket below
	bucketMu     sync.Mutex
	bucketTokens float64
	bucketAt     time.Time
	// the clock of that bucket; nil means time.Now (tests set it)
	now func() time.Time
}

// the rate, and the capacity, of a group's bucket of trial opens for records
// that match no ring key
const maxPairOpensPerSecond = 8192

var pairDropped atomic.Uint64

// says whether this group may spend a trial against the ring now, and counts
// the record when it may not
func (g *PinGroup) pairBudget() bool {
	now := time.Now
	if g.now != nil {
		now = g.now
	}
	t := now()
	g.bucketMu.Lock()
	defer g.bucketMu.Unlock()
	if g.bucketAt.IsZero() {
		g.bucketTokens = maxPairOpensPerSecond
	} else if dt := t.Sub(g.bucketAt).Seconds(); dt > 0 {
		g.bucketTokens = min(maxPairOpensPerSecond, g.bucketTokens+dt*maxPairOpensPerSecond)
	}
	g.bucketAt = t
	if g.bucketTokens > 0 {
		return true
	}
	pairDropped.Add(1)
	return false
}

// takes the opens a record that matched no key cost out of the bucket
func (g *PinGroup) noteFailure(opens int) {
	g.bucketMu.Lock()
	g.bucketTokens = max(-maxPairOpensPerSecond, g.bucketTokens-float64(opens))
	g.bucketMu.Unlock()
}

// builds an unpinned group over a ring that never changes
func NewPinGroup(ring *crypto.KeyRing) *PinGroup {
	return NewPinGroupFrom(NewRingSource(ring))
}

// builds an unpinned group over src, tried against the ring src holds when each
// record arrives
func NewPinGroupFrom(src *RingSource) *PinGroup {
	return &PinGroup{src: src, pinCh: make(chan struct{})}
}

// builds a group that is pinned from birth - the exact single-key behaviour
func PrePinned(keys *crypto.KeySet, keyID string) *PinGroup {
	ring := crypto.SingleEntry(keys, keyID)
	g := NewPinGroup(ring)
	g.pin(&ring.Entries()[0])
	return g
}

// tries the source's current ring on the first record of a group that has not
// paired and pins the entry that opens it
func (g *PinGroup) pair(dst, record, aad []byte) ([]byte, error) {
	g.src.mu.RLock()
	defer g.src.mu.RUnlock()
	if !g.pairBudget() {
		return nil, crypto.ErrNoRingMatch
	}
	pt, matched, err := g.src.ring.TryOpen(dst, record, aad)
	if err != nil {
		if errors.Is(err, crypto.ErrNoRingMatch) {
			g.noteFailure(len(g.src.ring.Entries()))
		}
		return nil, err
	}
	g.pin(matched)
	return pt, nil
}

// pins g to the key last is pinned to, for a session that begins with a record
// last opened (SetLeftHandler)
func (g *PinGroup) PairAs(last *PinGroup) bool {
	entry := last.Pinned()
	if entry == nil {
		return false
	}
	g.src.mu.RLock()
	defer g.src.mu.RUnlock()
	if !g.src.ring.Holds(entry.Keys) {
		return false
	}
	g.pin(entry)
	return g.Pinned().Keys == entry.Keys
}

func (g *PinGroup) pin(entry *crypto.RingEntry) {
	g.pinOnce.Do(func() {
		g.pinned.Store(entry)
		close(g.pinCh)
	})
}

// returns the pinned entry, or nil while pairing is still open
func (g *PinGroup) Pinned() *crypto.RingEntry {
	return g.pinned.Load()
}

// returns the pinned key's metering id: "" while unpinned, for a PrePinned
// group built without one, or for a nil group
func (g *PinGroup) KeyID() string {
	if g == nil {
		return ""
	}
	if e := g.pinned.Load(); e != nil {
		return e.KeyID
	}
	return ""
}

func (g *PinGroup) Key() string {
	if g == nil {
		return ""
	}
	if e := g.pinned.Load(); e != nil {
		return e.Key
	}
	return ""
}

// returns the channel that closes once the group is pinned
func (g *PinGroup) PinWait() <-chan struct{} { return g.pinCh }
