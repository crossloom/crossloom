package vp8channel

import (
	"encoding/binary"
	"time"

	"github.com/pion/webrtc/v4/pkg/media"

	"github.com/crossloom/crossloom/transport/rtc/internal/logger"
)

// holds the per-loop bookkeeping for writerLoop, extracted so the loop body
// stays within cognitive-complexity limits
type writerState struct {
	p                   *streamTransport
	keepaliveEvery      int
	idleTicks           int
	forceKeepaliveEvery int
	ticksSinceKeepalive int
	// the fewest ticks between two keyframes a relay asked for: one that takes
	// none of them asks without end
	keyframeGap int
	askedGap    int
	// holds a control frame that failed WriteSample and must be retried on the
	// next tick before consuming more frames
	pendingControl *packetBuffer
	// carries the single-peer data queue (
	data dataLane
	// a lossy sample that failed WriteSample, or the first datagram of the next
	// route split off by batchDatagramSampleFrom
	pendingDatagram []byte
}

func newWriterState(p *streamTransport) *writerState {
	return &writerState{
		p:                   p,
		keepaliveEvery:      max(int(keepaliveIdlePeriod/p.frameInterval), 1),
		askedGap:            max(int(keyframeAskedGap/p.frameInterval), 1),
		forceKeepaliveEvery: max(int(forceKeepalivePeriod/p.frameInterval), 1),
		keyframeGap:         max(int(keyframeRequestGap/p.frameInterval), 1),
		data: dataLane{
			out: p.data.out, acks: p.data.acks, conn: p.dataConn, window: p.dataWindow, trip: p.dataTrip, name: "data",
			line: lineWindow{relay: p.videoHold},
		},
	}
}

func (w *writerState) releasePending() {
	if w.pendingControl != nil {
		w.pendingControl.release()
	}
	w.data.release()
}

func (w *writerState) writeSample(data []byte) bool {
	return w.p.writeSampleLocked(data)
}

// how much later than the one before it a frame says it is
const frameStep = 12 * time.Microsecond

// serializes every WriteSample call on the shared video track behind a single
// mutex. pion's TrackLocalStaticSample.WriteSample is NOT safe for concurrent
// use
func (p *streamTransport) writeSampleLocked(data []byte) bool {
	return p.writeLocked(data, false)
}

// writes a frame the relay has to count as a keyframe
func (p *streamTransport) writeKeyframeLocked(data []byte) bool {
	return p.writeLocked(data, true)
}

func (p *streamTransport) writeLocked(data []byte, keyframe bool) bool {
	p.writeMu.Lock()
	defer p.writeMu.Unlock()
	if len(data) > epochHdrLen {
		p.lastData.Store(time.Now().UnixNano())
	}
	if p.carrier != nil && p.carrier.dress != nil {
		p.dressBuf = p.carrier.dress(p.dressBuf, data, keyframe)
		data = p.dressBuf
	}
	var written bool
	if p.sampleWriter != nil {
		written = p.sampleWriter(data)
	} else {
		written = p.track.WriteSample(media.Sample{Data: data, Duration: frameStep}) == nil
	}
	if written {
		p.limiter.Charge(len(data))
	}
	return written
}

// reports whether the bucket has room for a bulk frame of this size
func (p *streamTransport) readyToSend(frame []byte) bool {
	return p.limiter.Ready(len(frame))
}

// sends an empty keyframe: on a steady cadence, or when the relay asks for one
func (w *writerState) forceKeepalive() {
	w.ticksSinceKeepalive++
	due, gap := w.ticksSinceKeepalive >= w.forceKeepaliveEvery, w.keyframeGap
	if w.p.keyframesAsked {
		due, gap = false, w.askedGap
	}
	if !due && w.ticksSinceKeepalive >= gap && w.p.keyframeWanted.Load() {
		due = true
	}
	if !due {
		return
	}
	w.p.keyframeWanted.Store(false)
	logger.Debugf("vp8channel: keyframe")
	w.ticksSinceKeepalive = 0
	hdr := w.p.epochHeader()
	_ = w.p.writeKeyframeLocked(hdr[:])
}

// reports whether idle frames go out every tick, for a relay slow with a thin
// stream
func (p *streamTransport) busy() bool {
	return p.videoHold > 0 && time.Now().UnixNano()-p.lastData.Load() < int64(keepaliveBusy)
}

func (p *streamTransport) requestKeyframe() {
	p.keyframeWanted.Store(true)
}

func (w *writerState) drainControl() bool {
	if w.pendingControl != nil {
		if !w.writeSample(w.pendingControl.data) {
			return false
		}
		w.pendingControl.release()
		w.pendingControl = nil
	}
	for {
		select {
		case frame := <-w.p.control.out:
			w.idleTicks = 0
			if !w.writeSample(frame.data) {
				w.pendingControl = frame
				return false
			}
			frame.release()
		default:
			return true
		}
	}
}

// sends queued lossy datagrams after control frames and before reliable KCP
// data
func (w *writerState) drainDatagram() bool {
	if w.pendingDatagram != nil {
		if !w.writeSample(w.pendingDatagram) {
			return false
		}
		w.pendingDatagram = nil
	}
	for {
		select {
		case frame := <-w.p.datagram:
			if !w.p.readyToSend(frame) {
				w.pendingDatagram = frame
				return false
			}
			sample := w.batchDatagramSampleFrom(w.p.datagram, frame)
			w.idleTicks = 0
			if !w.writeSample(sample) {
				w.pendingDatagram = sample
				return false
			}
		default:
			return true
		}
	}
}

// packs first and the datagrams queued behind it that share its epoch header
// into one OLUB sample, up to batchSize packets and defaultMaxPayloadSize bytes
func (w *writerState) batchDatagramSampleFrom(src <-chan []byte, first []byte) []byte {
	if len(first) <= epochHdrLen || w.p.batchSize <= 1 {
		return first
	}
	sample := make([]byte, 0, defaultMaxPayloadSize)
	sample = append(sample, first[:epochHdrLen]...)
	sample = append(sample, datagramBatchMagic[:]...)
	sample = appendBatchPacket(sample, first[epochHdrLen:])
	for packets := 1; packets < w.p.batchSize; packets++ {
		select {
		case frame := <-src:
			if !sameEpochHeader(first, frame) {
				w.pendingDatagram = frame
				return sample
			}
			payload := frame[epochHdrLen:]
			if len(sample)+2+len(payload) > defaultMaxPayloadSize {
				w.pendingDatagram = frame
				return sample
			}
			sample = appendBatchPacket(sample, payload)
		default:
			if packets == 1 {
				return first
			}
			return sample
		}
	}
	return sample
}

// sends one batched data frame, or a keepalive when idle
func (w *writerState) drainData() {
	if w.data.flush(w.p, w.writeSample) {
		w.idleTicks = 0
		return
	}
	if w.data.heldBack {
		return
	}
	w.idleTicks++
	if w.idleTicks >= w.keepaliveEvery || w.p.busy() {
		w.idleTicks = 0
		hdr := w.p.epochHeader()
		_ = w.writeSample(hdr[:])
	}
}

// the single-peer data plane's KCP conn, nil while the plane is down or
// mid-restart
func (p *streamTransport) dataConn() *kcpConn {
	if rt := p.data.get(); rt != nil {
		return rt.conn
	}
	return nil
}

// sets the single-peer data plane's KCP send window
func (p *streamTransport) dataWindow(segments int) {
	if rt := p.data.get(); rt != nil {
		rt.sess.SetWindows(segments, 0)
	}
}

// the round trip the single-peer data plane measures
func (p *streamTransport) dataTrip() time.Duration {
	if rt := p.data.get(); rt != nil {
		return rt.trip()
	}
	return 0
}

func (p *streamTransport) writerLoop() {
	defer close(p.writerDone)

	ticker := time.NewTicker(p.frameInterval)
	defer ticker.Stop()

	w := newWriterState(p)
	defer w.releasePending()
	if p.keyframesAsked { // the first frame is a keyframe
		w.ticksSinceKeepalive = w.askedGap
		p.keyframeWanted.Store(true)
	}

	for {
		select {
		case <-p.closeCh:
			return
		case <-ticker.C:
			// priority 0: keep a decodable keyframe flowing for the SFU
			w.forceKeepalive()
			// priority 1+2: drain all control frames before any bulk data
			if !w.drainControl() {
				continue // a control frame is still failing; retry next tick
			}
			// priority 2: lossy datagrams go before reliable bulk data
			if !w.drainDatagram() {
				continue
			}
			// priority 3: drain a batched data frame (or send keepalive)
			w.drainData()
		}
	}
}

// drains a peer's outbound KCP queue and writes frames to the shared video
// track on the same frame ticker writerLoop uses for the client->server path,
// batching queued frames into one VP8 sample per tick
func (p *streamTransport) peerWriterPump(lane dataLane, done <-chan struct{}) {
	ticker := time.NewTicker(p.frameInterval)
	defer ticker.Stop()

	defer lane.release()

	for {
		select {
		case <-p.closeCh:
			return
		case <-done:
			return
		case <-ticker.C:
			lane.flush(p, p.writeSampleLocked)
		}
	}
}

func (p *streamTransport) canBatch(frame []byte) bool {
	return len(frame) > epochHdrLen && p.batchSize > 1
}

// coalesces up to batchSize KCP frames drained from src into a single VP8
// sample, bounded by defaultMaxPayloadSize
func (p *streamTransport) batchSampleFrom(
	src <-chan *packetBuffer,
	first *packetBuffer,
	dst []byte,
) ([]byte, *packetBuffer) {
	return p.batchSampleUpTo(src, first, dst, p.batchSize)
}

// batchSampleFrom with at most limit packets in the sample: a data lane under a
// cap asks for fewer
func (p *streamTransport) batchSampleUpTo(
	src <-chan *packetBuffer,
	first *packetBuffer,
	dst []byte,
	limit int,
) ([]byte, *packetBuffer) {
	if !p.canBatch(first.data) {
		return first.data, nil
	}

	sample := prepareBatchBuffer(dst, src, first.data, limit)
	sample = append(sample, first.data[:epochHdrLen]...)
	sample = append(sample, kcpBatchMagic[:]...)
	sample = appendBatchPacket(sample, first.data[epochHdrLen:])
	first.release()

	for packets := 1; packets < limit; packets++ {
		select {
		case frame, ok := <-src:
			if !ok {
				return sample, nil
			}
			if len(frame.data) <= epochHdrLen {
				frame.release()
				continue
			}
			payload := frame.data[epochHdrLen:]
			if len(sample)+2+len(payload) > defaultMaxPayloadSize {
				return sample, frame
			}
			sample = appendBatchPacket(sample, payload)
			frame.release()
		default:
			return sample, nil
		}
	}
	return sample, nil
}

func prepareBatchBuffer(dst []byte, src <-chan *packetBuffer, first []byte, limit int) []byte {
	packetSize := len(first) - epochHdrLen
	packetCount := max(min(limit, len(src)+1), 1)
	want := epochHdrLen + len(kcpBatchMagic) + packetCount*(batchLenLen+packetSize)
	if want > defaultMaxPayloadSize {
		want = defaultMaxPayloadSize
	}
	if cap(dst) < want {
		return make([]byte, 0, want)
	}
	return dst[:0]
}

// the length prefix appendBatchPacket puts before a packet
const batchLenLen = 2

func appendBatchPacket(dst, packet []byte) []byte {
	if len(packet) > 0xffff {
		return dst
	}
	var lenBuf [2]byte
	binary.BigEndian.PutUint16(lenBuf[:], uint16(len(packet)))
	dst = append(dst, lenBuf[:]...)
	return append(dst, packet...)
}
