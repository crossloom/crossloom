// package muxconn adapts a link.Link into an io.ReadWriteCloser suitable for
// driving a smux session
package muxconn

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/crossloom/crossloom/transport/rtc/internal/crypto"
	"github.com/crossloom/crossloom/transport/rtc/internal/logger"
	"github.com/crossloom/crossloom/transport/rtc/internal/transport"
)

var ErrClosed = errors.New("muxconn: closed")

var ErrWriteTimeout net.Error = writeTimeoutError{}

type writeTimeoutError struct{}

func (writeTimeoutError) Error() string { return "muxconn: write timeout waiting for transport" }

func (writeTimeoutError) Timeout() bool { return true }

func (writeTimeoutError) Temporary() bool { return true }

var errReadClosed error = closedReadError{}

type closedReadError struct{}

func (closedReadError) Error() string { return "muxconn: closed (EOF)" }

func (closedReadError) Unwrap() []error { return []error{io.EOF, ErrClosed} }

const (
	dataRecordAAD    = "olcrtc/muxconn/v2/data"
	controlRecordAAD = "olcrtc/muxconn/v2/control"

	// the buffered capacity of the Push -> Read pipeline
	inboundQueue = 128

	// the capacity each pooled plaintext buffer is born with
	pooledFrameCap = 64 * 1024

	// bounds how long Write waits for the transport to accept data
	writeReadyTimeout = 30 * time.Second

	// bounds how often a conn reports frames that failed to decrypt
	decryptLogInterval = 30 * time.Second

	// the smux frame header, as xtaci/smux lays it out
	smuxHeaderSize = 8
	smuxCmdSYN     = 0
	smuxCmdPSH     = 2

	// the id of the first stream a client's smux session opens
	smuxFirstStream = 3
)

// recycles plaintext buffers between Push (decrypts a wire frame into a buffer)
// and Read (consumes the buffer fully then returns it)
var frameBufPool = sync.Pool{
	New: func() any {
		b := make([]byte, 0, pooledFrameCap)
		return &b
	},
}

func acquireFrameBuf() *[]byte {
	bp, ok := frameBufPool.Get().(*[]byte)
	if !ok {
		b := make([]byte, 0, pooledFrameCap)
		return &b
	}
	*bp = (*bp)[:0]
	return bp
}

func releaseFrameBuf(bp *[]byte) {
	if bp == nil {
		return
	}
	// drop oversized buffers so a one-off huge frame can't poison the pool's
	// working set forever
	if cap(*bp) > pooledFrameCap*2 {
		return
	}
	*bp = (*bp)[:0]
	frameBufPool.Put(bp)
}

// an io.ReadWriteCloser over a transport.Transport with v2 record protection
type Conn struct {
	ln      transport.Transport
	send    func([]byte) error
	canSend func() bool // if nil, uses ln.CanSend
	// carries the candidate ring and the pin decision, shared with every conn
	// of the same peer
	group *PinGroup
	aad   []byte

	in        chan *[]byte
	closeOnce sync.Once
	closeCh   chan struct{}
	closed    atomic.Bool

	// holds the pool buffer whose tail is still in `leftover`
	leftoverBuf *[]byte
	leftover    []byte

	// counts every byte of plaintext opened from the peer, and payloadBytes
	// only the data of PSH frames addressed to a stream
	inBytes      atomic.Uint64
	payloadBytes atomic.Uint64

	// set once a SYN from the peer has opened a stream on this conn, for
	// PushSession
	opened atomic.Bool

	// counts Writes that waited out the full send deadline without the
	// transport ever accepting data
	writeStalls atomic.Uint32

	// decrypt failure accounting for the rate-limited log in Push, and by kind
	// for the client's handshake classifier
	decryptFails  atomic.Uint64
	decryptLogged atomic.Uint64
	decryptLogAt  atomic.Int64
	badMagic      atomic.Uint64
	authFailed    atomic.Uint64

	// reordering accounting for the rate-limited log in noteReordering
	reorderLogged atomic.Uint64
	reorderLogAt  atomic.Int64

	writeTimeout time.Duration

	// set once this conn has been told to say, under the session keys, that its
	// side has switched
	marked  atomic.Bool
	leaving atomic.Pointer[crypto.KeySet]

	// gathers small frames into shared records when the link asks for a write
	// interval; nil sends every Write as its own record
	batch *batcher
}

func (c *Conn) sendDeadline() time.Duration {
	if c.writeTimeout > 0 {
		return c.writeTimeout
	}
	return writeReadyTimeout
}

// new with an explicit pin group (multi-key server paths)
func NewGrouped(ln transport.Transport, g *PinGroup) *Conn {
	c := &Conn{
		ln:      ln,
		send:    ln.Send,
		group:   g,
		aad:     []byte(dataRecordAAD),
		in:      make(chan *[]byte, inboundQueue),
		closeCh: make(chan struct{}),
	}
	c.startBatching(ln.Features())
	return c
}

func NewControlGrouped(ln transport.Transport, g *PinGroup) *Conn {
	cp, ok := ln.(transport.ControlPlane)
	if !ok {
		return nil
	}
	c := &Conn{
		ln:      ln,
		send:    cp.ControlSend,
		canSend: cp.ControlCanSend,
		group:   g,
		aad:     []byte(controlRecordAAD),
		in:      make(chan *[]byte, inboundQueue),
		closeCh: make(chan struct{}),
	}
	cp.SetControlOnData(func(data []byte) { c.Push(data) })
	return c
}

func NewPeerGrouped(ln transport.PeerTransport, g *PinGroup, peerID string) *Conn {
	c := &Conn{
		ln: ln,
		send: func(data []byte) error {
			return ln.SendTo(peerID, data)
		},
		group:   g,
		aad:     []byte(dataRecordAAD),
		in:      make(chan *[]byte, inboundQueue),
		closeCh: make(chan struct{}),
	}
	c.startBatching(ln.Features())
	return c
}

func NewPeerControlUnboundGrouped(ln transport.Transport, g *PinGroup, peerID string) *Conn {
	cp, ok := ln.(transport.PeerControlPlane)
	if !ok {
		return nil
	}
	c := &Conn{
		ln: ln,
		send: func(data []byte) error {
			return cp.ControlSendTo(peerID, data)
		},
		canSend: func() bool {
			return cp.ControlPeerCanSend(peerID)
		},
		group:   g,
		aad:     []byte(controlRecordAAD),
		in:      make(chan *[]byte, inboundQueue),
		closeCh: make(chan struct{}),
	}
	return c
}

// exposes the conn's pin group (metering reads the pinned key id)
func (c *Conn) Group() *PinGroup { return c.group }

// hands an encrypted wire payload (one OnData event) to the conn
func (c *Conn) Push(ciphertext []byte) {
	if bufPtr := c.open(ciphertext); bufPtr != nil {
		c.take(bufPtr)
	}
}

// push for a peer that can start its smux session over under the same transport
// identity
func (c *Conn) PushSession(ciphertext []byte) []byte {
	bufPtr := c.open(ciphertext)
	if bufPtr == nil {
		return nil
	}
	first, opens := openedStreams(*bufPtr)
	if first && c.opened.Load() {
		record := slices.Clone(*bufPtr)
		releaseFrameBuf(bufPtr)
		return record
	}
	if opens {
		c.opened.Store(true)
	}
	c.take(bufPtr)
	return nil
}

// takes a record another conn of the same peer has opened and handed back
// (PushSession), as if this conn had opened it
func (c *Conn) PushOpened(record []byte) {
	bufPtr := acquireFrameBuf()
	*bufPtr = append(*bufPtr, record...)
	if _, opens := openedStreams(record); opens {
		c.opened.Store(true)
	}
	c.take(bufPtr)
}

// decrypts one wire payload into a pooled buffer under the group's keys
// (session.go), pinning the group's room key on the first record any ring entry
// opens
func (c *Conn) open(ciphertext []byte) *[]byte {
	bufPtr := acquireFrameBuf()
	pt, kind, err := c.group.open(*bufPtr, ciphertext, c.aad)
	if err == nil && kind != recordData {
		c.signalled(kind, pt)
		releaseFrameBuf(bufPtr)
		return nil
	}
	if err != nil {
		releaseFrameBuf(bufPtr)
		c.noteDecryptFailure(len(ciphertext), err)
		return nil
	}
	*bufPtr = pt
	return bufPtr
}

// acts on a record that was for the session itself
func (c *Conn) signalled(kind recordKind, frames []byte) {
	if kind == recordLeft || kind == recordBack {
		c.group.peerLeft(string(c.aad) == controlRecordAAD, frames)
	}
}

// sends the peer one record with nothing in it under the session keys
func (c *Conn) Mark() {
	if c == nil || !c.group.Switched() || !c.marked.CompareAndSwap(false, true) {
		return
	}
	go func() {
		err := c.waitSendReady()
		var record []byte
		if err == nil {
			record, err = c.group.Seal(nil, nil, c.aad)
		}
		if err == nil {
			err = c.send(record)
		}
		if err != nil {
			logger.Debugf("muxconn: switch marker not sent: %v", err)
		}
	}()
}

// has every stream open this conn writes from now on preceded by a farewell
// under keys, the session keys this side held before
func (c *Conn) SetLeaving(keys *crypto.KeySet) {
	if c != nil {
		c.leaving.Store(keys)
	}
}

// sends the farewell ahead of record when record opens a stream and there is a
// session to leave
func (c *Conn) sendFarewell(record []byte) {
	keys := c.leaving.Load()
	if keys == nil {
		return
	}
	if _, opens := openedStreams(record); !opens {
		return
	}
	bye, err := keys.SealInto(nil, farewell, c.aad)
	if err == nil {
		err = c.send(bye)
	}
	if err != nil {
		logger.Debugf("muxconn: farewell not sent: %v", err)
	}
}

// counts an opened record and queues it for Read
func (c *Conn) take(bufPtr *[]byte) {
	pt := *bufPtr
	c.inBytes.Add(uint64(len(pt)))
	c.payloadBytes.Add(streamPayloadLen(pt))
	c.noteReordering()
	if c.closed.Load() {
		releaseFrameBuf(bufPtr)
		return
	}
	select {
	case c.in <- bufPtr:
	case <-c.closeCh:
		releaseFrameBuf(bufPtr)
	}
}

// reports the record reordering the pinned key has seen on this conn's lane
func (c *Conn) ReorderStats() crypto.ReorderStats {
	if c == nil {
		return crypto.ReorderStats{}
	}
	keys := c.group.sendKeys()
	if keys == nil {
		return crypto.ReorderStats{}
	}
	return keys.ReorderStats(c.aad)
}

// logs, at most once per decryptLogInterval, when records on this lane have
// arrived out of order since the last report
func (c *Conn) noteReordering() {
	stats := c.ReorderStats()
	total := stats.Skipped + stats.Late
	if total == 0 || total == c.reorderLogged.Load() {
		return
	}
	now := time.Now().UnixNano()
	last := c.reorderLogAt.Load()
	if last != 0 && now-last < int64(decryptLogInterval) {
		return
	}
	if !c.reorderLogAt.CompareAndSwap(last, now) {
		return
	}
	c.reorderLogged.Store(total)
	logger.Debugf("muxconn: records out of order on this lane so far: %d skipped, %d arrived late, %d still missing",
		stats.Skipped, stats.Late, stats.Skipped-min(stats.Late, stats.Skipped))
}

// records an undecryptable frame and logs the first one plus a periodic summary
// carrying how many were dropped since the last report
func (c *Conn) noteDecryptFailure(size int, err error) {
	switch {
	case errors.Is(err, crypto.ErrBadRecordMagic), errors.Is(err, crypto.ErrRecordTooShort):
		c.badMagic.Add(1)
	case errors.Is(err, crypto.ErrAuthentication), errors.Is(err, crypto.ErrNoRingMatch):
		c.authFailed.Add(1)
	}
	total := c.decryptFails.Add(1)
	now := time.Now().UnixNano()
	if total == 1 {
		c.decryptLogAt.Store(now)
		c.decryptLogged.Store(total)
		logger.Warnf("muxconn: decrypt failed len=%d: %v", size, err)
		return
	}
	last := c.decryptLogAt.Load()
	if now-last < int64(decryptLogInterval) {
		return
	}
	if !c.decryptLogAt.CompareAndSwap(last, now) {
		return
	}
	dropped := total - c.decryptLogged.Swap(total)
	logger.Warnf("muxconn: decrypt failed for %d more frames in the last %s, latest len=%d: %v",
		dropped, decryptLogInterval, size, err)
}

// reports the plaintext this conn has opened from the peer since it was created
func (c *Conn) InboundBytes() uint64 {
	if c == nil {
		return 0
	}
	return c.inBytes.Load()
}

// reports the smux payload this conn has opened from the peer since it was
// created
func (c *Conn) PayloadBytes() uint64 {
	if c == nil {
		return 0
	}
	return c.payloadBytes.Load()
}

// returns the payload a plaintext record carries for streams: the data of its
// PSH frames with a non-zero stream id
func streamPayloadLen(record []byte) uint64 {
	var total uint64
	for len(record) >= smuxHeaderSize {
		version, cmd := record[0], record[1]
		if version != 1 && version != 2 {
			return total
		}
		body := min(int(binary.LittleEndian.Uint16(record[2:4])), len(record)-smuxHeaderSize)
		if cmd == smuxCmdPSH && binary.LittleEndian.Uint32(record[4:8]) != 0 {
			total += uint64(body)
		}
		record = record[smuxHeaderSize+body:]
	}
	return total
}

// reports whether the SYN frames of a plaintext record open a session's first
// stream (smuxFirstStream)
func openedStreams(record []byte) (bool, bool) {
	var first, opens bool
	for len(record) >= smuxHeaderSize {
		version, cmd := record[0], record[1]
		if version != 1 && version != 2 {
			return first, opens
		}
		body := min(int(binary.LittleEndian.Uint16(record[2:4])), len(record)-smuxHeaderSize)
		if id := binary.LittleEndian.Uint32(record[4:8]); cmd == smuxCmdSYN && id != 0 {
			first = first || id == smuxFirstStream
			opens = true
		}
		record = record[smuxHeaderSize+body:]
	}
	return first, opens
}

// reports whether a Write has waited out the whole send deadline with the
// transport never once accepting data
func (c *Conn) SendStalled() bool {
	if c == nil {
		return false
	}
	return c.writeStalls.Load() > 0
}

// counts inbound records this conn could not open, by kind
type DecryptStats struct {
	BadMagic   uint64
	AuthFailed uint64
}

func (c *Conn) DecryptStats() DecryptStats {
	return DecryptStats{BadMagic: c.badMagic.Load(), AuthFailed: c.authFailed.Load()}
}

func (c *Conn) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	if len(c.leftover) == 0 {
		bufPtr, ok := c.takeFrame()
		if !ok {
			return 0, errReadClosed
		}
		c.leftoverBuf = bufPtr
		c.leftover = *bufPtr
	}
	n := copy(p, c.leftover)
	c.leftover = c.leftover[n:]
	c.recycleIfDrained()

	// greedily pull additional frames already sitting in the queue, without
	// blocking
	for n < len(p) && len(c.leftover) == 0 {
		select {
		case bufPtr, ok := <-c.in:
			if !ok {
				return n, nil
			}
			data := *bufPtr
			m := copy(p[n:], data)
			n += m
			if m < len(data) {
				c.leftoverBuf = bufPtr
				c.leftover = data[m:]
			} else {
				releaseFrameBuf(bufPtr)
			}
		default:
			return n, nil
		}
	}
	return n, nil
}

// blocks until a frame is available or the conn is closed
func (c *Conn) takeFrame() (*[]byte, bool) {
	select {
	case bufPtr, ok := <-c.in:
		if !ok {
			return nil, false
		}
		return bufPtr, true
	case <-c.closeCh:
		select {
		case bufPtr, ok := <-c.in:
			if !ok {
				return nil, false
			}
			return bufPtr, true
		default:
			return nil, false
		}
	}
}

func (c *Conn) recycleIfDrained() {
	if len(c.leftover) == 0 && c.leftoverBuf != nil {
		releaseFrameBuf(c.leftoverBuf)
		c.leftoverBuf = nil
	}
}

// encrypts p and ships it to the link as a single message
func (c *Conn) Write(p []byte) (int, error) {
	if c.batch == nil {
		return c.writeRecord(p)
	}
	if err := c.awaitLink(); err != nil {
		return 0, err
	}
	return c.batch.add(p, c.closeCh)
}

// seals p as one record and sends it
func (c *Conn) writeRecord(p []byte) (int, error) {
	if err := c.awaitLink(); err != nil {
		return 0, err
	}
	c.sendFarewell(p)
	enc, err := c.group.Seal(nil, p, c.aad)
	if err != nil {
		return 0, fmt.Errorf("encrypt: %w", err)
	}
	if err := c.send(enc); err != nil {
		return 0, fmt.Errorf("send: %w", err)
	}
	return len(p), nil
}

// blocks until a record may go: the link accepts data and the group knows which
// key the peer holds
func (c *Conn) awaitLink() error {
	if err := c.waitSendReady(); err != nil {
		if errors.Is(err, ErrWriteTimeout) {
			c.writeStalls.Add(1)
		}
		return err
	}
	c.writeStalls.Store(0)
	// sealing under a guessed key would hand the peer a frame it silently drops
	// and desynchronise the smux stream, so wait for the pin
	select {
	case <-c.group.PinWait():
		return nil
	case <-c.closeCh:
		return ErrClosed
	}
}

// blocks until the link accepts data, the conn closes, or writeReadyTimeout
// elapses
func (c *Conn) waitSendReady() error {
	const (
		fastSpinAttempts = 16
		slowPollDelay    = 2 * time.Millisecond
	)
	canSend := c.canSend
	if canSend == nil {
		canSend = c.ln.CanSend
	}
	for range fastSpinAttempts {
		if c.closed.Load() {
			return ErrClosed
		}
		if canSend() {
			return nil
		}
		runtime.Gosched()
	}

	deadline := time.NewTimer(c.sendDeadline())
	defer deadline.Stop()
	ticker := time.NewTicker(slowPollDelay)
	defer ticker.Stop()
	for {
		if c.closed.Load() {
			return ErrClosed
		}
		if canSend() {
			return nil
		}
		select {
		case <-c.closeCh:
			return ErrClosed
		case <-deadline.C:
			return ErrWriteTimeout
		case <-ticker.C:
		}
	}
}

// unblocks any pending Read with errReadClosed and returns every queued inbound
// buffer to the pool
func (c *Conn) Close() error {
	c.closeOnce.Do(func() {
		c.closed.Store(true)
		close(c.closeCh)
		c.drainInbound()
	})
	return nil
}

func (c *Conn) drainInbound() {
	for {
		select {
		case bufPtr := <-c.in:
			releaseFrameBuf(bufPtr)
		default:
			return
		}
	}
}
