package vp8channel

import (
	"slices"
	"strings"
	"time"

	"github.com/pion/rtp"
	"github.com/pion/rtp/codecs"
	"github.com/pion/webrtc/v4"

	"github.com/crossloom/crossloom/transport/rtc/internal/logger"
	"github.com/crossloom/crossloom/transport/rtc/internal/transport/common"
)

// bounds how many out-of-order RTP packets the reorder buffer holds while
// waiting for a gap to fill
const reorderWindow = 256

// bounds how long a gap is kept open for the packet that is missing from it
const reorderHold = 300 * time.Millisecond

// reordered RTP packets normally carry an MTU-sized payload
const maxRetainedRTPPayloadCap = 2 * 1024

// bounds one reassembled VP8 frame
const maxAssembledFrameSize = 4 * defaultMaxPayloadSize

// the longest frame handed on behind a gap: the transport's own with all that
// is around it
const maxPassedOnFrame = defaultMaxPayloadSize + 4*1024

const (
	// s in a VP8 payload descriptor's first byte (RFC 7741)
	vp8FlagStart = 0x10
	// the longest descriptor vp8Payloader writes: the flags and a picture id of
	// 15 bits
	vp8DescriptorMax = 4
)

// reports whether RTP sequence a precedes b using wrap-around aware comparison
// (RFC 1982 serial arithmetic on uint16)
func seqLess(a, b uint16) bool {
	// bit15 of the wrap-around difference is the serial sign bit: set means a
	// precedes b
	return (a-b)&0x8000 != 0
}

type reorderBuffer struct {
	// what waits behind a gap, in sequence order
	held    []heldPacket
	free    []*rtp.Packet
	nextSeq uint16
	started bool
	// says what a packet is to its frame; nil where nothing is handed on behind
	// a gap
	edges func(*rtp.Packet) frameEdges
}

// a packet behind a gap or, with no pkt, the place of a run of them that was
// handed on
type heldPacket struct {
	pkt *rtp.Packet
	frameEdges
	// the first number it stands for and count how many: one for a packet
	seq, count uint16
	// when the gap in front of it was noticed
	since time.Time
}

func newReorderBuffer() *reorderBuffer {
	return &reorderBuffer{}
}

// adds pkt and synchronously delivers packets now available in strict sequence
// order
func (b *reorderBuffer) push(pkt *rtp.Packet, deliver, ahead func(*rtp.Packet)) {
	if !b.started {
		b.started = true
		b.nextSeq = pkt.SequenceNumber
	}
	// drop packets older than our current position: already delivered, or
	// skipped past as lost
	if seqLess(pkt.SequenceNumber, b.nextSeq) {
		return
	}
	now := time.Now()
	at, ok := b.hold(pkt, now)
	if !ok {
		return
	}
	if b.edges != nil && pkt.SequenceNumber != b.nextSeq {
		b.passOn(at, ahead)
	}
	b.drain(deliver)
	// holding a full window behind a hole, or a hole open for longer than
	// reorderHold, means its packets are genuinely lost
	for len(b.held) > 0 && (len(b.held) > reorderWindow || now.Sub(b.held[0].since) > reorderHold) {
		b.nextSeq = b.held[0].seq
		b.drain(deliver)
	}
}

// puts a copy of pkt in its place and says where that is; false for a packet
// that was handed on already
func (b *reorderBuffer) hold(pkt *rtp.Packet, now time.Time) (int, bool) {
	seq := pkt.SequenceNumber
	var edges frameEdges
	if b.edges != nil && seq != b.nextSeq {
		edges = b.edges(pkt)
	}
	at := len(b.held)
	for at > 0 && seqLess(seq, b.held[at-1].seq) {
		at--
	}
	if at > 0 && seq-b.held[at-1].seq < b.held[at-1].count {
		same := &b.held[at-1]
		if same.pkt == nil {
			return 0, false
		}
		b.recycle(same.pkt)
		same.pkt, same.frameEdges = b.clone(pkt), edges
		return at - 1, true
	}
	h := heldPacket{pkt: b.clone(pkt), frameEdges: edges, seq: seq, count: 1, since: now}
	if at < len(b.held) {
		h.since = b.held[at].since // a repair: the gap is as old as it was
	}
	b.held = slices.Insert(b.held, at, h)
	return at, true
}

// hands on what the packet at `at` lets through, whatever is missing in front
// of it
func (b *reorderBuffer) passOn(at int, ahead func(*rtp.Packet)) {
	if b.held[at].opens {
		at = b.release(at, ahead)
	}
	if first, last, ok := b.wholeFrame(at); ok {
		b.handOn(first, last, ahead)
		return
	}
	if b.held[at].opens && !b.held[at].alone {
		at++ // it stays, and is what the next one may have waited for
	}
	for at < len(b.held) && b.held[at].alone && !b.waits(at) {
		at = b.handOn(at, at, ahead) + 1
	}
}

// hands on the packets in front of `at` that waited for others of their frames
func (b *reorderBuffer) release(at int, ahead func(*rtp.Packet)) int {
	for i := 0; i < at; i++ {
		if b.held[i].alone {
			behind := len(b.held) - at
			i = b.handOn(i, i, ahead)
			at = len(b.held) - behind
		}
	}
	return at
}

// reports whether the packet at `at` may only have overtaken others of its
// frame
func (b *reorderBuffer) waits(at int) bool {
	for _, later := range b.held[at+1:] {
		if later.opens {
			return false
		}
	}
	for ; !b.held[at].opens; at-- {
		if at == 0 || !b.adjoins(at) {
			return true
		}
	}
	return b.held[at].owed
}

// hands on the packets held from first to last and returns where the run is
// that stands for them
func (b *reorderBuffer) handOn(first, last int, ahead func(*rtp.Packet)) int {
	run := heldPacket{seq: b.held[first].seq, since: b.held[first].since}
	add := func(h heldPacket) {
		run.count += h.count
		run.opens = run.opens || h.opens
	}
	for _, h := range b.held[first : last+1] {
		ahead(h.pkt)
		b.recycle(h.pkt)
		add(h)
	}
	// runs side by side are one
	if first > 0 && b.held[first-1].pkt == nil && b.adjoins(first) {
		first--
		run.seq, run.since = b.held[first].seq, b.held[first].since
		add(b.held[first])
	}
	if last+1 < len(b.held) && b.held[last+1].pkt == nil && b.adjoins(last+1) {
		last++
		add(b.held[last])
	}
	b.held = slices.Replace(b.held, first, last+1, run)
	return first
}

// says from where to where the frame is held that the packet at `at` is of;
// false while a part of it is missing
func (b *reorderBuffer) wholeFrame(at int) (int, int, bool) {
	first, last := at, at
	size := len(b.held[at].pkt.Payload)
	for !b.held[last].ends {
		last++
		if last == len(b.held) || !b.follows(last) {
			return 0, 0, false
		}
		size += len(b.held[last].pkt.Payload)
	}
	for !b.held[first].opens {
		if first == 0 || !b.follows(first) {
			return 0, 0, false
		}
		first--
		size += len(b.held[first].pkt.Payload)
	}
	return first, last, size <= maxPassedOnFrame
}

// reports whether nothing is missing between the one held at i and the one
// before it
func (b *reorderBuffer) adjoins(i int) bool {
	return b.held[i-1].seq+b.held[i-1].count == b.held[i].seq
}

// reports whether both are packets, one after the other
func (b *reorderBuffer) follows(i int) bool {
	return b.held[i].pkt != nil && b.held[i-1].pkt != nil && b.adjoins(i)
}

func (b *reorderBuffer) drain(deliver func(*rtp.Packet)) {
	n := 0
	for n < len(b.held) && b.held[n].seq == b.nextSeq {
		h := b.held[n]
		n++
		b.nextSeq += h.count
		if h.pkt != nil {
			deliver(h.pkt)
			b.recycle(h.pkt)
		}
	}
	b.held = slices.Delete(b.held, 0, n)
}

func (b *reorderBuffer) clone(pkt *rtp.Packet) *rtp.Packet {
	var clone *rtp.Packet
	if last := len(b.free) - 1; last >= 0 {
		clone = b.free[last]
		b.free = b.free[:last]
	} else {
		clone = &rtp.Packet{}
	}
	clone.Header = pkt.Header
	if cap(clone.Payload) < len(pkt.Payload) {
		clone.Payload = make([]byte, len(pkt.Payload))
	} else {
		clone.Payload = clone.Payload[:len(pkt.Payload)]
	}
	copy(clone.Payload, pkt.Payload)
	return clone
}

func (b *reorderBuffer) recycle(pkt *rtp.Packet) {
	pkt.Header = rtp.Header{}
	if cap(pkt.Payload) > maxRetainedRTPPayloadCap {
		pkt.Payload = nil
	} else {
		pkt.Payload = pkt.Payload[:0]
	}
	b.free = append(b.free, pkt)
}

// packetizes a sample as pion's does with picture ids on
type vp8Payloader struct {
	pictureID uint16
}

// the payload descriptor of the next sample's packets, but for the S of the
// first
func (p *vp8Payloader) descriptor() []byte {
	id := p.pictureID
	p.pictureID = (id + 1) & 0x7fff
	switch {
	case id == 0:
		return []byte{0}
	case id < 0x80:
		return []byte{0x80, 0x80, byte(id)}
	default:
		return []byte{0x80, 0x80, 0x80 | byte(id>>8), byte(id)}
	}
}

func (p *vp8Payloader) Payload(mtu uint16, sample []byte) [][]byte {
	if len(sample) == 0 || int(mtu) <= vp8DescriptorMax {
		return nil
	}
	descriptor := p.descriptor()
	room := int(mtu) - len(descriptor)
	ends, alone := shares(sample, min(epochHdrLen, len(sample)), len(sample), room, room)
	packets := make([][]byte, 0, len(ends))
	start := 0
	for i, end := range ends {
		packet := append(make([]byte, 0, len(descriptor)+addressEntryLen+end-start), descriptor...)
		switch {
		case i == 0:
			packet[0] |= vp8FlagStart
		case alone:
			packet = appendAddressEntry(packet, sample[tokenOff:epochHdrLen])
		}
		packets = append(packets, append(packet, sample[start:end]...))
		start = end
	}
	return packets
}

type vp8FrameState struct {
	vp8Pkt codecs.VP8Packet
	frameShares
}

// puts the shares of one frame together, in the order of their packets
type frameShares struct {
	frameBuf []byte
	// the last share that was read alone, as a frame of its own
	alone       []byte
	lastSeq     uint16
	haveLastSeq bool
	// set while frameBuf holds the frame from its first share on
	frameValid bool
	// set once a share of the frame was not read alone: what was in it comes
	// with the whole frame
	owed bool
}

func (s *frameShares) drop() {
	s.frameValid = false
	s.frameBuf = s.frameBuf[:0]
}

// drops what there is of a frame when a packet is missing in front of seq
func (s *frameShares) follow(seq uint16) {
	if s.haveLastSeq && seq != s.lastSeq+1 {
		s.drop()
	}
	s.lastSeq, s.haveLastSeq = seq, true
}

// takes a packet's share and returns what can be read with it
func (s *frameShares) add(share, batch []byte, opens, ends bool, first func([]byte) []byte) ([]byte, bool) {
	own := readAlone(s.alone, batch)
	if own != nil {
		s.alone = own
	}
	if opens {
		s.frameBuf = s.frameBuf[:0]
		s.frameValid, s.owed = true, false
	}
	if len(s.frameBuf)+len(share) > maxAssembledFrameSize {
		// a frame this large is not something the writer can produce, so the
		// marker bit is never coming
		s.drop()
	}
	if !s.frameValid {
		return own, false
	}
	s.frameBuf = append(s.frameBuf, share...)
	owed := own == nil
	if opens && !ends {
		own, owed = readFirst(first(s.frameBuf))
	}
	s.owed = s.owed || owed
	if !ends {
		return own, false
	}
	s.frameValid = false
	if !s.owed {
		return own, false
	}
	return s.frameBuf, true
}

// reads what processRTPPacket goes by: S opens a frame, the marker ends it
func (*vp8FrameState) edges(pkt *rtp.Packet) frameEdges {
	var read codecs.VP8Packet
	share, err := read.Unmarshal(pkt.Payload)
	if err != nil {
		return frameEdges{ends: pkt.Marker}
	}
	edges := frameEdges{ends: pkt.Marker, alone: readsAlone(share)}
	if read.S == 1 {
		edges.open(share)
	}
	return edges
}

// returns a VP8 frame's payload when it is whole or pkt can be read alone, nil
// otherwise
func (s *vp8FrameState) processRTPPacket(pkt *rtp.Packet) []byte {
	s.follow(pkt.SequenceNumber)
	share, err := s.vp8Pkt.Unmarshal(pkt.Payload)
	if err != nil {
		s.drop()
		return nil
	}
	frame, whole := s.add(share, share, s.vp8Pkt.S == 1, pkt.Marker, func(first []byte) []byte { return first })
	if whole && len(frame) < epochHdrLen {
		return nil
	}
	return frame
}

func (p *streamTransport) handleRemoteTrack(track *webrtc.TrackRemote, _ *webrtc.RTPReceiver) {
	// the carrier's own codec is read
	if !p.carrier.accepts(track.Codec().MimeType) {
		go p.drainTrack(track)
		return
	}

	// we don't reset KCP here
	go p.readVP8Track(track)
}

func (p *streamTransport) drainTrack(track *webrtc.TrackRemote) {
	buf := make([]byte, rtpBufSize)
	for {
		if _, _, err := track.Read(buf); err != nil {
			return
		}
	}
}

// the RFC 2198 wrapper a track can arrive in; see common.REDPrimary
const mimeTypeRED = "video/red"

func (p *streamTransport) readVP8Track(track *webrtc.TrackRemote) {
	red := strings.EqualFold(track.Codec().MimeType, mimeTypeRED)
	reader := newTrackReader(p.carrier)
	buf := make([]byte, rtpBufSize)
	var rtpCount, frameCount int
	onFrame := func(frame []byte) {
		frameCount++
		p.handleIncomingFrame(frame)
	}

	for {
		n, _, err := track.Read(buf)
		if err != nil {
			logger.Infof("vp8channel: readVP8Track closed track=%s rtp=%d frames=%d err=%v",
				track.ID(), rtpCount, frameCount, err)
			return
		}
		rtpCount++

		pkt := &rtp.Packet{}
		if pkt.Unmarshal(buf[:n]) != nil {
			continue
		}
		if red {
			payloadType, data, unwrapErr := common.REDPrimary(pkt.Payload)
			if unwrapErr != nil {
				continue
			}
			pkt.PayloadType = payloadType
			pkt.Payload = data
		}
		reader.push(pkt, onFrame)
	}
}

// turns the RTP packets of one track into frames
type trackReader struct {
	reorder *reorderBuffer
	// builds the frame at the position, ahead the ones that are whole behind a
	// gap in it
	inOrder, ahead frameAssembler
}

func newTrackReader(c *carrier) *trackReader {
	r := &trackReader{reorder: newReorderBuffer(), inOrder: c.assembler(), ahead: c.assembler()}
	r.reorder.edges = r.inOrder.edges
	return r
}

// adds a packet of the track and hands on the frames it completes, each valid
// until onFrame returns
func (r *trackReader) push(pkt *rtp.Packet, onFrame func([]byte)) {
	build := func(state frameAssembler) func(*rtp.Packet) {
		return func(ordered *rtp.Packet) {
			if frame := state.processRTPPacket(ordered); frame != nil {
				onFrame(frame)
			}
		}
	}
	r.reorder.push(pkt, build(r.inOrder), build(r.ahead))
}
