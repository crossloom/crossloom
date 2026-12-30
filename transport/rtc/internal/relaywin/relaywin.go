// package relaywin bounds what a sender has handed a relay for one destination
// and the destination has not yet taken off it
package relaywin

import (
	"sync"
	"time"

	"github.com/crossloom/crossloom/transport/rtc/internal/logger"
)

const (
	// 192 KiB a destination
	DefaultWindow = 192 << 10
	// a sender held this long since its last mark marks again
	DefaultProbeAfter = time.Second
	// a destination that has held a sender this long without an echo is let go
	DefaultDeadAfter = 120 * time.Second
	// how often a held sender looks again, for the probe and the dead check
	DefaultRetry = DefaultProbeAfter / 4

	// a MarkEvery left zero is this part of the window
	markDivisor = 8

	// the least a window sized for its leg shrinks to when the Timing names no
	// MinWindow
	DefaultMinWindow = 16 << 10
	// a window sized down still marks at least this far apart, so a small
	// window does not spend its leg on marks
	minMarkEvery = 2 << 10
	// how long a sized window measures the rate its destination takes bytes at
	// before it sizes itself again
	rateInterval = time.Second
	rateSamples  = 10
	// where a sized window starts, before it has measured its leg
	firstSizedWindow = 64 << 10
)

type Timing struct {
	// how many bytes may be in flight to one destination
	Window uint64
	// how many bytes to a destination go between two marks
	MarkEvery uint64
	// DeadAfter and Retry: see DefaultProbeAfter, DefaultDeadAfter and
	// DefaultRetry
	ProbeAfter time.Duration
	DeadAfter  time.Duration
	Retry      time.Duration
	// when set, sizes each destination's window for its leg
	Horizon time.Duration
	// the least a sized window shrinks to
	MinWindow uint64
}

func (t Timing) withDefaults() Timing {
	if t.Window == 0 {
		t.Window = DefaultWindow
	}
	if t.MarkEvery == 0 {
		t.MarkEvery = max(t.Window/markDivisor, 1)
	}
	if t.ProbeAfter <= 0 {
		t.ProbeAfter = DefaultProbeAfter
	}
	if t.DeadAfter <= 0 {
		t.DeadAfter = DefaultDeadAfter
	}
	if t.Retry <= 0 {
		t.Retry = DefaultRetry
	}
	if t.Horizon > 0 {
		if t.MinWindow == 0 {
			t.MinWindow = DefaultMinWindow
		}
		t.MinWindow = min(t.MinWindow, t.Window)
	}
	return t
}

type state struct {
	sent      uint64    // bytes handed to the relay for the destination
	marked    uint64    // sent, as of the last mark
	echoed    uint64    // the highest count the destination has echoed
	active    bool      // the window holds: an echo came, or Arm
	markedAt  time.Time // when the last mark went out
	heldSince time.Time // when the window filled, cleared by every echo
	// when a sender was first held since Room last let one go
	waitingSince time.Time
	epoch        uint64 // replaced by Reset, ResetAll and Bump; never zero
	// closed when a sender held on the window may go on
	wake chan struct{}

	// the window now: Window, or what its leg sized it to (Timing.Horizon)
	size      uint64
	markEvery uint64
	// what a sized window measures of its leg, nil when the window is not sized
	leg *legMeasure
}

// what a sized window measures of its leg
type legMeasure struct {
	// and rateFrom start the interval the destination's rate is measured over
	rateSince time.Time
	rateFrom  uint64
	held      bool
	// the last rateSamples rates measured with a sender held, in bytes a
	// second, next the slot the next one takes
	rates [rateSamples]float64
	next  int
}

// the window toward every destination of one sender, keyed by whatever the
// carrier addresses a destination by
type Windows struct {
	timing Timing

	mu      sync.Mutex
	windows map[string]*state
	// every byte counted against a window since New, where a new window's count
	// starts. epochs is the last epoch handed out
	count  uint64
	epochs uint64
}

// returns a Windows with no window open, sized by t
func New(t Timing) *Windows {
	return &Windows{
		timing:  t.withDefaults(),
		windows: make(map[string]*state),
	}
}

// the timing in force, its zero fields filled in: a held sender waits Retry
// between looks
func (w *Windows) Timing() Timing { return w.timing }

// reports whether a send to key may go now
func (w *Windows) Room(key string, now time.Time) (bool, bool, uint64) {
	w.mu.Lock()
	defer w.mu.Unlock()
	st := w.windows[key]
	if st == nil || !st.active || st.sent-st.echoed < st.size {
		if st != nil {
			st.heldSince, st.waitingSince = time.Time{}, time.Time{}
		}
		return true, false, 0
	}
	if st.leg != nil {
		st.leg.held = true
	}
	if st.heldSince.IsZero() {
		st.heldSince = now
	}
	if st.waitingSince.IsZero() {
		st.waitingSince = now
	}
	if held := now.Sub(st.heldSince); held >= w.timing.DeadAfter {
		// the destination is not named: the key is the carrier's address for
		// it, which does not go into a log
		logger.Infof("relaywin: no echo for %s with %d bytes in flight - window off",
			held.Round(time.Second), st.sent-st.echoed)
		st.active = false
		st.heldSince, st.waitingSince = time.Time{}, time.Time{}
		return true, false, 0
	}
	if now.Sub(st.markedAt) >= w.timing.ProbeAfter {
		st.marked, st.markedAt = st.sent, now
		return false, true, st.sent
	}
	return false, false, 0
}

// counts n bytes handed to the relay for key, opening its window if there is
// none
func (w *Windows) Sent(key string, n int, now time.Time) (bool, uint64) {
	w.mu.Lock()
	defer w.mu.Unlock()
	st := w.open(key)
	add := uint64(max(n, 0))
	st.sent += add
	w.count += add
	due := st.sent-st.marked >= st.markEvery ||
		(!st.active && now.Sub(st.markedAt) >= w.timing.ProbeAfter)
	if !due {
		return false, 0
	}
	st.marked, st.markedAt = st.sent, now
	return true, st.sent
}

// takes the destination's echo of counter without a clock
func (w *Windows) ApplyEcho(key string, counter uint64) (bool, bool) {
	return w.ApplyEchoAt(key, counter, time.Time{})
}

// takes the destination's echo of counter, come back at now
func (w *Windows) ApplyEchoAt(key string, counter uint64, now time.Time) (bool, bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	st := w.windows[key]
	if st == nil || counter <= st.echoed || counter > st.sent {
		return false, false
	}
	turnedOn := !st.active
	st.active = true
	st.echoed = counter
	st.heldSince = time.Time{}
	if st.leg != nil && !now.IsZero() {
		w.measure(st, counter, now)
	}
	st.wakeSenders()
	return true, turnedOn
}

// the window toward key now: Window, or for a sized window its first size until
// its leg has sized it
func (w *Windows) Size(key string) uint64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	if st := w.windows[key]; st != nil {
		return st.size
	}
	return w.timing.Window
}

func (w *Windows) Look(key string) (bool, uint64, bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	st := w.windows[key]
	if st == nil {
		return false, 0, false
	}
	return st.active, st.sent - st.echoed, true
}

// turns key's window on without an echo, opening it if there is none
func (w *Windows) Arm(key string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	st := w.open(key)
	if !st.active {
		st.active = true
		st.heldSince = time.Time{}
	}
}

// forgets key's window: the destination starts over, and what was counted
// toward it means nothing to what comes after
func (w *Windows) Reset(key string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if st := w.windows[key]; st != nil {
		close(st.wake)
		delete(w.windows, key)
	}
}

// forgets every window, as Reset does one, and wakes every parked sender
func (w *Windows) ResetAll() {
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, st := range w.windows {
		close(st.wake)
	}
	clear(w.windows)
}

// gives key's window a new epoch and keeps its counts
func (w *Windows) Bump(key string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if st := w.windows[key]; st != nil {
		st.epoch = w.nextEpoch()
		st.waitingSince = time.Time{}
		st.wakeSenders()
	}
}

// the epoch of key's window, opening the window if there is none
func (w *Windows) Epoch(key string) uint64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.open(key).epoch
}

// reports whether key's window is on with more than a Window and slack in
// flight, or has held a sender for ProbeAfter by now
func (w *Windows) Over(key string, slack uint64, now time.Time) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	st := w.windows[key]
	if st == nil || !st.active {
		return false
	}
	if !st.waitingSince.IsZero() && now.Sub(st.waitingSince) >= w.timing.ProbeAfter {
		return true
	}
	// compared past the window, so no slack can wrap the sum
	inFlight := st.sent - st.echoed
	return inFlight > st.size && inFlight-st.size > slack
}

// the channel closed the next time a sender held on key's window may go on
func (w *Windows) Wake(key string) <-chan struct{} {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.open(key).wake
}

func (w *Windows) Len() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return len(w.windows)
}

// returns key's window, opening one at the session's count if there is none
func (w *Windows) open(key string) *state {
	st := w.windows[key]
	if st == nil {
		st = &state{
			sent: w.count, marked: w.count, echoed: w.count,
			epoch: w.nextEpoch(),
			wake:  make(chan struct{}),
			size:  w.timing.Window, markEvery: w.timing.MarkEvery,
		}
		if w.timing.Horizon > 0 {
			st.leg = &legMeasure{}
			w.resize(st, min(max(firstSizedWindow, w.timing.MinWindow), w.timing.Window))
		}
		w.windows[key] = st
	}
	return st
}

// takes an echo of counter, come back at now, into a sized window's rate and,
// once a rateInterval has passed, sizes the window again from the best rate its
// leg has shown in the last rateSamples intervals
func (w *Windows) measure(st *state, counter uint64, now time.Time) {
	leg := st.leg
	if leg.rateSince.IsZero() {
		leg.rateSince, leg.rateFrom, leg.held = now, counter, false
		return
	}
	elapsed := now.Sub(leg.rateSince)
	if elapsed < rateInterval {
		return
	}
	if leg.held {
		leg.rates[leg.next] = float64(counter-leg.rateFrom) / elapsed.Seconds()
		leg.next = (leg.next + 1) % rateSamples
		best := 0.0
		for _, rate := range leg.rates {
			best = max(best, rate)
		}
		want := uint64(best * w.timing.Horizon.Seconds())
		w.resize(st, min(max(want, w.timing.MinWindow), w.timing.Window))
	}
	leg.rateSince, leg.rateFrom, leg.held = now, counter, false
}

// gives a window a new size and marks it in proportion
func (w *Windows) resize(st *state, size uint64) {
	st.size = size
	st.markEvery = max(size*w.timing.MarkEvery/w.timing.Window, min(minMarkEvery, w.timing.MarkEvery))
}

// hands out an epoch no window has had
func (w *Windows) nextEpoch() uint64 {
	w.epochs++
	return w.epochs
}

// releases every sender parked on the window and arms the next wait
func (st *state) wakeSenders() {
	close(st.wake)
	st.wake = make(chan struct{})
}
