package vp8channel

import (
	"cmp"
	"time"
)

const (
	// a lane whose peer is on a slower line, a phone's mobile network as often
	// as not, has what it keeps under way stand in that line's queue. 1024
	// segments are a second of a line of 10 Mbit/s
	lineQueued = 120 * time.Millisecond
	lineAim    = 80 * time.Millisecond
	lineClear  = 60 * time.Millisecond
	// the window of a session that knows nothing of its line
	lineStart = 256
	// a window is judged once it has held the lane back for a round trip as
	// long as the one measured just then
	lineSettle = 100 * time.Millisecond
	lineLook   = 250 * time.Millisecond
)

// how many segments a data lane may have under way for the line in front of its
// peer
type lineWindow struct {
	// what the relay itself may add to a round trip, not taken for a queue
	relay time.Duration
	// the window, zero before the first change. queued says it has met a queue
	limit  int
	queued bool
	// since when the window is what holds the lane back, zero while it is not,
	// and since when that has lasted for a round trip
	heldAt, since int64
	// the shortest round trip seen, low the shortest since the window settled,
	// zero until it has
	least, low time.Duration
	// the window in front of the last cuts in a row, zero without one, and
	// cutAt the round trip they began at
	before int
	cutAt  time.Duration
}

func (w *lineWindow) window(most int) int {
	return min(cmp.Or(w.limit, lineStart), most)
}

// weighs the round trip KCP measures against the shortest one, with underway
// segments not answered yet
func (w *lineWindow) judge(now int64, trip time.Duration, underway, most int) bool {
	if trip <= 0 {
		return false
	}
	w.least = min(cmp.Or(w.least, trip), trip)
	limit := w.window(most)
	if 4*underway < 3*limit || underway > limit {
		// what holds the lane back is not the window, or still the one before a
		// cut
		w.heldAt = 0
		return false
	}
	w.heldAt = cmp.Or(w.heldAt, now)
	if time.Duration(now-w.heldAt) < trip {
		w.since, w.low = now, 0
		return false
	}
	settled := time.Duration(now-w.since) - lineSettle
	if settled < 0 {
		return false
	}
	w.low = min(cmp.Or(w.low, trip), trip)
	if w.low >= w.least+w.relay+lineClear && settled < lineLook {
		return false
	}
	w.heldAt = 0
	w.limit = min(w.next(limit, underway), most)
	return w.limit != limit
}

// the window after one of limit segments with underway not answered
func (w *lineWindow) next(limit, underway int) int {
	over, aim := w.low-w.least-w.relay, w.least+w.relay+lineAim
	if over <= lineQueued {
		w.before = 0
		switch {
		case over >= lineClear, w.queued && limit < 2*minCapWindow:
			w.queued = true
			return limit + limit/8
		case w.queued:
			return limit + limit/4
		default:
			return 2 * limit
		}
	}
	w.queued = true
	if w.before == 0 {
		w.before, w.cutAt = limit, w.low
	} else if w.pathIsLonger(limit, aim) {
		limit, w.least, w.before = w.before, w.low, 0
		return limit
	}
	if limit <= minCapWindow {
		w.least, w.before = w.low, 0
		return limit + limit/8
	}
	return max(int(int64(underway)*int64(aim)/int64(w.low)), minCapWindow)
}

// reports whether the last cuts, down to limit, say that what keeps the round
// trip over aim is not the lane's own queue
func (w *lineWindow) pathIsLonger(limit int, aim time.Duration) bool {
	made := max(w.cutAt*time.Duration(limit)/time.Duration(w.before), aim)
	return limit <= max(w.before/2, minCapWindow) && w.low > (w.cutAt+made)/2
}
