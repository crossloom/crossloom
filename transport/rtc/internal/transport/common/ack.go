package common

import "sync"

type AckTracker struct {
	mu      sync.Mutex
	pending map[uint32]*AckWaiter
}

// the per-message acknowledgement state handed to a sender
type AckWaiter struct {
	mu        sync.Mutex
	crc       uint32
	total     int
	acked     []bool
	remaining int
	notify    chan struct{}
}

func NewAckTracker() *AckTracker {
	return &AckTracker{pending: make(map[uint32]*AckWaiter)}
}

// installs a waiter for (seq, crc) covering total fragments and returns it
func (t *AckTracker) Register(seq, crc uint32, total int) *AckWaiter {
	w := &AckWaiter{
		crc:       crc,
		total:     total,
		acked:     make([]bool, total),
		remaining: total,
		notify:    make(chan struct{}, 1),
	}
	t.mu.Lock()
	t.pending[seq] = w
	t.mu.Unlock()
	return w
}

func (t *AckTracker) Unregister(seq uint32) {
	t.mu.Lock()
	delete(t.pending, seq)
	t.mu.Unlock()
}

// records that fragIdx of seq is acknowledged. crc must match the waiter's crc,
// otherwise the ack is ignored (it is from an older message whose seq was
// reused)
func (t *AckTracker) Mark(seq, crc uint32, fragIdx int) bool {
	t.mu.Lock()
	w, ok := t.pending[seq]
	t.mu.Unlock()
	if !ok {
		return false
	}
	w.mu.Lock()
	if w.crc != crc || fragIdx < 0 || fragIdx >= w.total || w.acked[fragIdx] {
		w.mu.Unlock()
		return false
	}
	w.acked[fragIdx] = true
	w.remaining--
	w.mu.Unlock()
	select {
	case w.notify <- struct{}{}:
	default:
	}
	return true
}

func (w *AckWaiter) Pending() []int {
	w.mu.Lock()
	defer w.mu.Unlock()
	out := make([]int, 0, w.remaining)
	for i, ok := range w.acked {
		if !ok {
			out = append(out, i)
		}
	}
	return out
}

func (w *AckWaiter) Done() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.remaining == 0
}

// returns the channel that ticks on every Mark
func (w *AckWaiter) Notify() <-chan struct{} {
	return w.notify
}
