package vkcalls

import (
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// the VK_TEAMS stall: a link that every state the session can read calls up
// while nothing moves

const (
	// ICE restarts within stallWindow are a loop
	stallRestarts = 3
	stallWindow   = 60 * time.Second

	// perf-stat reports in a row without a single reply on the producer command
	// channel are a silent SFU
	stallSilentTicks = 6

	reasonICERestartLoop  = "ice_restart_loop"
	reasonSFUSilent       = "sfu_silent"
	reasonSignalingClosed = "signaling_closed"
	reasonPeerFailed      = "peer_connection_failed"
	reasonRenegotiation   = "renegotiation_failed"
)

type stallWatch struct {
	now func() time.Time

	mu        sync.Mutex
	ufrag     string
	restarted []time.Time

	replies atomic.Uint64
	seen    uint64
	armed   bool
	silent  int
}

func newStallWatch() *stallWatch {
	return &stallWatch{now: time.Now}
}

// records the ICE credentials the generation connected with
func (w *stallWatch) seed(offer string) {
	if w == nil {
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	w.ufrag = iceUfrag(offer)
}

func (w *stallWatch) offer(sdp string) (string, bool) {
	if w == nil {
		return "", false
	}
	ufrag := iceUfrag(sdp)
	w.mu.Lock()
	defer w.mu.Unlock()
	if ufrag == "" || ufrag == w.ufrag {
		return "", false
	}
	w.ufrag = ufrag
	now := w.now()
	kept := w.restarted[:0]
	for _, at := range w.restarted {
		if now.Sub(at) < stallWindow {
			kept = append(kept, at)
		}
	}
	kept = append(kept, now)
	w.restarted = kept
	if len(kept) >= stallRestarts {
		return reasonICERestartLoop, true
	}
	return "", false
}

// counts a message on the producer command channel
func (w *stallWatch) replied() {
	if w == nil {
		return
	}
	w.replies.Add(1)
}

// judges the interval since the last report: called once per perf-stat report
// sent
func (w *stallWatch) tick() (string, bool) {
	if w == nil {
		return "", false
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if count := w.replies.Load(); count != w.seen {
		w.seen = count
		w.armed = true
		w.silent = 0
		return "", false
	}
	if !w.armed {
		return "", false
	}
	w.silent++
	if w.silent >= stallSilentTicks {
		return reasonSFUSilent, true
	}
	return "", false
}

// the first ICE username fragment of an SDP: the session's, since every section
// of a bundled offer carries the same one
func iceUfrag(sdp string) string {
	const key = "a=ice-ufrag:"
	at := strings.Index(sdp, key)
	if at < 0 {
		return ""
	}
	rest := sdp[at+len(key):]
	if end := strings.IndexAny(rest, "\r\n"); end >= 0 {
		rest = rest[:end]
	}
	return strings.TrimSpace(rest)
}
