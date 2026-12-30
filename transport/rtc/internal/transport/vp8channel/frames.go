package vp8channel

import (
	"cmp"
	"encoding/binary"
	"sync"

	"github.com/crossloom/crossloom/transport/rtc/internal/kcp"
)

const (
	// how many milliseconds of KCP timestamps one bucket of the delivery count
	// spans
	deliveryBucketMs = 250
	// the fewest pushed packets a judgement rests on, and minJudgedFrames the
	// fewest frames they came in
	minJudgedPushes = 64
	minJudgedFrames = 24
	// the fewest KCP packets a dark spell or a cut leaves a frame
	minFramePackets = 4

	// a peer that puts every frame together and reads them in order holds what
	// follows a lost packet until its repair is in
	lossyShare  = 0.75
	cappedShare = 0.9
	firstCut    = 0.8
	// a path that loses the same share whatever the frames are is not helped by
	// smaller ones
	cutGain     = 1.0 / 3
	flatBuckets = 120
	// a capped lane whose cap holds data back raises it by a quarter after
	// raiseBuckets, and that is on trial as well
	raiseBuckets    = 4
	maxRaiseBuckets = 64
	// losses come in bursts, a phone between two cells, and leave a path as
	// good as it was
	cleanShare = 0.95

	// where the timestamp sits in a KCP segment header
	kcpTSOff = 8
)

// turns kcp-go's timestamps, uint32 milliseconds that wrap every 49.7 days,
// into a count that keeps rising
type stampClock struct {
	newest int64
	seen   bool
}

func (c *stampClock) at(ts uint32) int64 {
	if !c.seen {
		return int64(ts)
	}
	return c.newest + int64(int32(ts-uint32(c.newest)))
}

// moves the count on to ts, the stamp of a push
func (c *stampClock) pushed(ts uint32) {
	c.newest, c.seen = max(c.newest, c.at(ts)), true
}

// counts the packets with a push a conn sends and the packets of
// acknowledgements that come back for them, both under the timestamp of the
// packet's last push
type deliveryTrack struct {
	mu        sync.Mutex
	clock     stampClock
	buckets   [32]deliveryBucket
	newestAck int64 // the bucket of the newest push acknowledged, zero for none
}

// one bucket of the count; id is the unwrapped timestamp over deliveryBucketMs
// plus one, zero for an unused bucket
type deliveryBucket struct {
	id int64
	delivery
}

// what became of the packets of some frames
type delivery struct {
	pushes, acks, frames, sizes int
}

func (d *delivery) add(o delivery) {
	d.pushes += o.pushes
	d.acks += o.acks
	d.frames += o.frames
	d.sizes += o.sizes
}

// the share of the pushed packets that got through and back
func (d *delivery) share() float64 { return float64(d.acks) / float64(d.pushes) }

// reports whether d is enough for so many judgements
func (d *delivery) fills(judgements int) bool {
	return d.pushes >= judgements*minJudgedPushes && d.frames >= judgements*minJudgedFrames
}

// how many packets the frame of the average packet held
func (d *delivery) frame() float64 { return float64(d.sizes) / float64(d.pushes) }

// adds d under the push timestamp ts and returns its bucket
func (t *deliveryTrack) count(ts uint32, d delivery) int64 {
	t.mu.Lock()
	defer t.mu.Unlock()
	if d.pushes > 0 {
		t.clock.pushed(ts)
	}
	at := t.clock.at(ts)
	id := at/deliveryBucketMs + 1
	if !t.clock.seen || at < 0 || at > t.clock.newest {
		return id
	}
	if d.acks > 0 {
		t.newestAck = max(t.newestAck, id)
	}
	b := &t.buckets[id%int64(len(t.buckets))]
	if b.id != id {
		if d.pushes == 0 || id < b.id {
			return id
		}
		*b = deliveryBucket{id: id}
	}
	b.add(d)
	return id
}

// clears the buckets that have all they are going to get, those from before the
// one in front of the newest acknowledged
func (t *deliveryTrack) take(from int64) delivery {
	t.mu.Lock()
	defer t.mu.Unlock()
	var d delivery
	if t.newestAck == 0 {
		return d
	}
	for i := range t.buckets {
		b := &t.buckets[i]
		if b.id == 0 || b.id >= t.newestAck-1 {
			continue
		}
		if b.id >= from {
			d.add(b.delivery)
		}
		*b = deliveryBucket{}
	}
	return d
}

// the most KCP packets a data lane puts in one frame
type frameCap struct {
	// the cap, zero for none, in force since the bucket changedAt. newest is
	// the newest bucket a push went out in
	limit         int
	newest, since int64
	changedAt     int64
	seen          delivery
	// whether the cap left data queued since it last changed
	held bool
	// what the last judgement of this size saw if it read as lossy, and clean
	// whether any has read clean
	lossy delivery
	clean bool
	// the size a change on trial was made from, more than the cap for a cut and
	// less for a raise, zero with none on trial
	triedFrom int
	cutShare  float64
	wait      int64
	// the size that read clean until the losses came, zero for none
	home int
	// the share smaller frames read when they did not help, or the smallest
	// ones, what the path answers whatever their size, taken for that until
	// flatUntil
	flat      float64
	flatUntil int64
}

// counts a packet with a push that went out under timestamp ts
func (f *frameCap) pushed(track *deliveryTrack, ts uint32) {
	f.newest = max(f.newest, track.count(ts, delivery{pushes: 1}))
}

// counts the frame packets pushes went out in, under the timestamp of its last
// one
func (f *frameCap) wrote(track *deliveryTrack, ts uint32, packets int) {
	track.count(ts, delivery{frames: 1, sizes: packets * packets})
}

// drops the evidence gathered so far, and what was pushed before now
func (f *frameCap) forget() {
	f.seen, f.lossy, f.since, f.triedFrom = delivery{}, delivery{}, f.newest+1, 0
}

// halves the cap, down to minFramePackets, as the lane goes dark, and reports
// whether it changed
func (f *frameCap) halve(full int) bool {
	before := f.limit
	f.set(max(cmp.Or(before, full)/2, minFramePackets), full)
	f.home, f.wait = 0, 0
	f.forget()
	return f.limit != before
}

// puts a cap in force, none at full or over it
func (f *frameCap) set(limit, full int) {
	if limit >= full {
		limit = 0
	}
	f.limit, f.since, f.changedAt = limit, f.newest+1, f.newest
	f.held, f.lossy, f.clean, f.triedFrom = false, delivery{}, false, 0
}

// weighs what came back of the packets whose answers are all in (deliveryTrack)
// and changes the cap when there is enough of it. full is how many packets a
// sample holds
func (f *frameCap) judge(track *deliveryTrack, full int) (float64, bool) {
	f.seen.add(track.take(f.since))
	size, need := cmp.Or(f.limit, full), 1
	if f.triedFrom > size {
		need = 2
	}
	if !f.seen.fills(need) {
		return 0, false
	}
	if f.triedFrom > size && !f.helps(f.seen.share()) && !f.seen.fills(2*need) {
		return 0, false // it decides over a cut for the next half a minute
	}
	d, before := f.seen, f.limit
	f.seen = delivery{}
	if d.acks == 0 {
		// a relay that stopped forwarding for a while, and no loss: the lane's
		// dark spells deal with that
		f.lossy = delivery{}
		return 0, false
	}
	f.weigh(&d, size, full)
	return d.share(), f.limit != before
}

// decides over the cap by what became of frames of up to size packets
func (f *frameCap) weigh(d *delivery, size, full int) {
	line, best := cappedShare, f.best()
	if f.limit == 0 {
		line = lossyShare
	}
	// a cap is for the big frames: the losses of small ones it would leave as
	// they are
	share, big := d.share(), 2*d.frame() >= float64(size)
	clean, from, before := share >= cleanShare*best, f.triedFrom, f.lossy
	f.triedFrom, f.lossy = 0, delivery{}
	lossy, raised := big && share < line*best, from > 0 && from < size
	switch {
	case from > size && !f.helps(share):
		f.set(from, full)
		f.home, f.flat, f.flatUntil = 0, share, f.newest+flatBuckets
	case lossy && raised:
		f.set(from, full)
		f.wait = min(2*max(f.wait, raiseBuckets), maxRaiseBuckets)
	case lossy:
		f.weighLosses(d, before, size, full)
	case share >= cleanShare && f.home > size:
		f.set(f.home, full)
		f.home = 0
	default:
		f.clean = f.clean || big && clean
		f.raise(size, full, raised)
	}
}

// cuts the frames, of up to size packets now, once the judgement before this
// one was lossy as well
func (f *frameCap) weighLosses(d *delivery, before delivery, size, full int) {
	f.lossy = *d
	if before.pushes == 0 {
		return
	}
	d.add(before)
	if size > minFramePackets {
		f.cut(d, size, full)
	} else {
		f.lossy, f.flat, f.flatUntil = delivery{}, d.share(), f.newest+flatBuckets
	}
}

// reports whether a share is worth the cut on trial
func (f *frameCap) helps(share float64) bool {
	return share >= min(f.cutShare+(1-f.cutShare)*cutGain, 2*f.cutShare)
}

// the share the path can be expected to bring back
func (f *frameCap) best() float64 {
	if f.newest < f.flatUntil {
		return f.flat
	}
	return 1
}

// lets the frames, of up to size packets now, grow by a quarter if the cap has
// held data back for long enough. worked says that the raise before has just
// come through its trial
func (f *frameCap) raise(size, full int, worked bool) {
	if worked {
		f.wait = 0
	}
	if f.held && f.newest-f.changedAt >= max(f.wait, raiseBuckets) {
		f.set(size+max(size/4, 1), full)
		f.triedFrom = size
	}
}

// caps the frames, of up to size packets now, at what came back of them
func (f *frameCap) cut(d *delivery, size, full int) {
	back := d.share() * d.frame()
	if f.limit == 0 {
		back *= firstCut
	}
	if f.clean {
		f.home = size
	}
	f.set(min(max(int(back), minFramePackets), size-1), full)
	f.triedFrom, f.cutShare, f.wait = size, d.share(), 0
}

type packetStamp struct {
	push, pushSN, ack uint32
	pushed, acked     bool
}

// walks a KCP packet for its packetStamp. kcp-go packs acknowledgements first
// and a packet of them alone is walked to its end
func stampsOf(segs []byte) packetStamp {
	var st packetStamp
	for len(segs) >= kcp.Overhead {
		ts := binary.LittleEndian.Uint32(segs[kcpTSOff:])
		switch segs[kcpCmdOff] {
		case kcp.CmdPush:
			st.push, st.pushSN, st.pushed = ts, binary.LittleEndian.Uint32(segs[kcpSNOff:]), true
		case kcp.CmdAck:
			st.ack, st.acked = ts, true
		}
		size := binary.LittleEndian.Uint32(segs[kcpLenOff:])
		rest := segs[kcp.Overhead:]
		if uint64(size) > uint64(len(rest)) {
			break
		}
		segs = rest[size:]
	}
	return st
}
