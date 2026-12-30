package vp8channel

import (
	"encoding/binary"
	"hash/crc32"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/crossloom/crossloom/transport/rtc/internal/kcp"

	"github.com/crossloom/crossloom/transport/rtc/internal/logger"
)

// the size of the CRC32 trailer appended to every KCP packet on the wire
const wireCRCLen = 4

// rate-limits the drop/truncation warnings
const warnInterval = 5 * time.Second

// uses the Castagnoli polynomial for hardware-accelerated checksums (SSE4.2 on
// amd64) on this throughput hot path
var crcTable = crc32.MakeTable(crc32.Castagnoli)

// a net.PacketConn implementation that bridges kcp-go on top of the vp8channel
// byte-message provider
type kcpConn struct {
	out chan<- *packetBuffer
	// when set, takes the packets that only acknowledge the peer, so the lane
	// writes them ahead of its queued data
	acks      chan<- *packetBuffer
	in        chan *packetBuffer
	inPools   [4]sync.Pool
	outPools  [4]sync.Pool
	closed    chan struct{}
	closeOnce sync.Once

	// epochHdr is prepended to every outgoing KCP packet so that the peer can
	// detect a session restart on our side
	hdrMu    sync.RWMutex
	epochHdr [epochHdrLen]byte

	// counts packets discarded because the inbound queue was full, corrupt
	// counts packets rejected by the CRC check
	dropped      atomic.Uint64
	corrupt      atomic.Uint64
	lastWarnNano atomic.Int64

	// when the peer last answered a push or a window probe, on monoNow's clock
	lastAck   atomic.Int64
	holdEvery atomic.Int64
	probeAt   atomic.Int64
	// guards probeBuf, the newest push held back, which probe() sends again
	// when the next one is due
	probeMu  sync.Mutex
	probeBuf []byte
	probeOut []byte

	// how many packets may wait on out before a sender waits for the writer; 0,
	// as on the control plane, is no bound
	maxUnsent atomic.Int64
	room      chan struct{}

	// the widest receive window the peer has named, in segments, zero until it
	// has said anything (notePeer)
	peerWindow atomic.Int64

	// the number of the push KCP sends next, answered that of the oldest one
	// the peer still waits for (noteSent, notePeer, underway)
	sent, answered atomic.Uint32

	// counts the packets with a push the data lane writes and the
	// acknowledgements that come back for them, for the lane's frame cap
	delivery deliveryTrack
}

type packetBuffer struct {
	data []byte
	pool *sync.Pool
	// when WritePacket queued the packet, on monoNow's clock; zero on the
	// inbound side
	queued int64
}

func packetBufferClass(size int) (int, int, bool) {
	switch {
	case size <= 256:
		return 0, 256, true
	case size <= 512:
		return 1, 512, true
	case size <= 1024:
		return 2, 1024, true
	case size <= 1536:
		return 3, 1536, true
	default:
		return 0, size, false
	}
}

func acquirePacketBuffer(pools *[4]sync.Pool, size int) *packetBuffer {
	class, capacity, pooled := packetBufferClass(size)
	if !pooled {
		return &packetBuffer{data: make([]byte, size)}
	}
	pool := &pools[class]
	if value := pool.Get(); value != nil {
		packet, ok := value.(*packetBuffer)
		if ok {
			packet.data = packet.data[:size]
			packet.pool = pool
			return packet
		}
	}
	return &packetBuffer{data: make([]byte, size, capacity), pool: pool}
}

func (p *packetBuffer) release() {
	if p == nil || p.pool == nil {
		return
	}
	pool := p.pool
	p.pool = nil
	p.data = p.data[:0]
	pool.Put(p)
}

// re-points the outgoing frame header (used to update the dst epoch after the
// peer is latched)
func (c *kcpConn) setHeader(hdr [epochHdrLen]byte) {
	c.hdrMu.Lock()
	c.epochHdr = hdr
	c.hdrMu.Unlock()
}

func newKCPConn(out chan<- *packetBuffer, inboundCap int, epochHdr [epochHdrLen]byte) *kcpConn {
	if inboundCap <= 0 {
		inboundCap = 1024
	}
	conn := &kcpConn{
		out:      out,
		in:       make(chan *packetBuffer, inboundCap),
		closed:   make(chan struct{}),
		room:     make(chan struct{}, 1),
		epochHdr: epochHdr,
	}
	return conn
}

// blocks while the writer has maxUnsent packets or more to write
func (c *kcpConn) awaitWriter() error {
	for {
		limit := c.maxUnsent.Load()
		if limit <= 0 || int64(len(c.out)) < limit {
			return nil
		}
		select {
		case <-c.room:
		case <-c.closed:
			return net.ErrClosed
		}
	}
}

// the writer's side of awaitWriter, called every tick
func (c *kcpConn) tookPackets(limit int) {
	c.maxUnsent.Store(int64(limit))
	if len(c.out) >= limit {
		return
	}
	select {
	case c.room <- struct{}{}:
	default: // a wake is already waiting to be read
	}
}

// hands an incoming wire payload to the KCP read loop
func (c *kcpConn) deliver(payload []byte) {
	if len(payload) < wireCRCLen {
		c.corrupt.Add(1)
		return
	}
	body := payload[:len(payload)-wireCRCLen]
	want := binary.BigEndian.Uint32(payload[len(payload)-wireCRCLen:])
	if crc32.Checksum(body, crcTable) != want {
		c.corrupt.Add(1)
		return
	}
	c.notePeer(body)
	packet := acquirePacketBuffer(&c.inPools, len(body))
	copy(packet.data, body)
	select {
	case c.in <- packet:
	case <-c.closed:
		packet.release()
	default:
		packet.release()
		c.warnRateLimitedf("inbound queue full, dropped %d packet(s) (corrupt=%d)",
			c.dropped.Add(1), c.corrupt.Load())
	}
}

// reads what a packet of the peer's says of the pushes
func (c *kcpConn) notePeer(body []byte) {
	if len(body) < kcp.Overhead || binary.LittleEndian.Uint32(body) != kcpConvID {
		return
	}
	if answers(body) {
		c.lastAck.Store(monoNow())
	}
	if st := stampsOf(body); st.acked {
		c.delivery.count(st.ack, delivery{acks: 1})
	}
	if una := binary.LittleEndian.Uint32(body[kcpUNAOff:]); ahead(una, c.sent.Load()) <= 0 {
		later(&c.answered, una)
	}
	most(&c.peerWindow, int64(binary.LittleEndian.Uint16(body[kcpWndOff:])))
}

func most(v *atomic.Int64, n int64) {
	for {
		was := v.Load()
		if n <= was || v.CompareAndSwap(was, n) {
			return
		}
	}
}

// reads the number of the last push of a packet KCP sends
func (c *kcpConn) noteSent(packet []byte) {
	if st := stampsOf(packet); st.pushed {
		later(&c.sent, st.pushSN+1)
	}
}

func later(number *atomic.Uint32, sn uint32) {
	for {
		was := number.Load()
		if ahead(sn, was) <= 0 || number.CompareAndSwap(was, sn) {
			return
		}
	}
}

// how far a push is in front of another, less than zero behind it
func ahead(push, other uint32) int {
	return int(int32(push - other))
}

// how many pushes are not answered yet, counted from the oldest
func (c *kcpConn) underway() int {
	return max(ahead(c.sent.Load(), c.answered.Load()), 0)
}

// emits at most one warning per warnInterval so a sustained drop storm cannot
// itself become the problem
func (c *kcpConn) warnRateLimitedf(format string, args ...any) {
	now := time.Now().UnixNano()
	last := c.lastWarnNano.Load()
	if now-last < int64(warnInterval) {
		return
	}
	if !c.lastWarnNano.CompareAndSwap(last, now) {
		return
	}

	logger.Warnf("vp8channel: "+format, args...)
}

func (c *kcpConn) ReadPacket(p []byte) (int, error) {
	select {
	case packet := <-c.in:
		n := copy(p, packet.data)
		packet.release()
		return n, nil
	case <-c.closed:
		return 0, net.ErrClosed
	}
}

// has WritePacket drop pushes but one per every; zero lets them all through,
// and the push kept to probe with goes
func (c *kcpConn) hold(every time.Duration) {
	c.probeAt.Store(0)
	c.holdEvery.Store(int64(every))
	if every == 0 {
		c.probeMu.Lock()
		c.probeBuf = c.probeBuf[:0]
		c.probeMu.Unlock()
	}
}

// reports whether WritePacket drops p: a push, while pushes are held back
func (c *kcpConn) withheld(p []byte) bool {
	if c.holdEvery.Load() == 0 || answers(p) || !pushes(p) {
		return false
	}
	c.keepProbe(p)
	return true
}

// remembers a push that was dropped rather than sent, as the one probe() sends
// while the lane is dark
func (c *kcpConn) keepProbe(p []byte) {
	c.probeMu.Lock()
	defer c.probeMu.Unlock()
	if c.holdEvery.Load() != 0 { // the spell may have ended since p was held back
		c.probeBuf = append(c.probeBuf[:0], p...)
	}
}

// sends the newest push held back, once per hold interval, so the peer has
// something to answer while the lane is dark
func (c *kcpConn) probe() {
	every := c.holdEvery.Load()
	now, at := monoNow(), c.probeAt.Load()
	if every == 0 || now < at {
		return
	}
	c.probeMu.Lock()
	c.probeOut = append(c.probeOut[:0], c.probeBuf...)
	c.probeMu.Unlock()
	if len(c.probeOut) == 0 { // due still, for the next push held back
		return
	}
	if !c.probeAt.CompareAndSwap(at, now+every) {
		return
	}
	// the lane's own writer calls this, and it is what drains the queue, so a
	// probe waits for no room
	packet := c.wrap(c.probeOut)
	select {
	case c.out <- packet:
	default:
		packet.release()
	}
}

func (c *kcpConn) WritePacket(p []byte) error {
	c.noteSent(p)
	if c.withheld(p) {
		return nil
	}
	return c.enqueue(p)
}

// builds the wire packet for a KCP packet
func (c *kcpConn) wrap(p []byte) *packetBuffer {
	packet := acquirePacketBuffer(&c.outPools, epochHdrLen+len(p)+wireCRCLen)
	packet.queued = monoNow()
	buf := packet.data
	c.hdrMu.RLock()
	copy(buf, c.epochHdr[:])
	c.hdrMu.RUnlock()
	copy(buf[epochHdrLen:], p)
	binary.BigEndian.PutUint32(buf[epochHdrLen+len(p):], crc32.Checksum(p, crcTable))
	return packet
}

// wraps a KCP packet for the wire and queues it for the lane
func (c *kcpConn) enqueue(p []byte) error {
	packet := c.wrap(p)
	if c.acks != nil && answers(p) && !pushes(p) {
		select {
		case c.acks <- packet:
			return nil
		default: // full: it waits with the data
		}
	}
	select {
	case c.out <- packet:
		return nil
	case <-c.closed:
		packet.release()
		return net.ErrClosed
	}
}

func (c *kcpConn) Close() error {
	c.closeOnce.Do(func() { close(c.closed) })
	return nil
}
