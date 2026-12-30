package vp8channel

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/crossloom/crossloom/transport/rtc/internal/kcp"
)

// both peers establish a KCP session with the same convid
const kcpConvID = 0xC0FFEE01

// KCP tuning targets a lossy, bursty provider (VP8 over an SFU)
const (
	// the longest KCP packet, 24 bytes of KCP's own included
	kcpMTU = 1136

	// send/receive window in segments
	kcpSndWnd = 4096
	kcpRcvWnd = 4096

	kcpPacedSndWnd = 512

	// in milliseconds, is two things to kcp-go
	kcpInterval = 100

	// length prefix for our message framing on top of KCP stream mode
	kcpLenPrefix = 4

	// hard cap on a single message
	kcpMaxMessage = 8 * 1024 * 1024
)

var ErrKCPMessageTooLarge = errors.New("vp8channel: kcp message exceeds maximum size")

// owns the KCP session and the goroutine that pumps reassembled messages from
// KCP up to cfg.OnData
type kcpRuntime struct {
	conn      *kcpConn
	sess      *kcp.Session
	readDone  chan struct{}
	writeMu   sync.Mutex // serializes framed writes; also guards writeBuf
	writeBuf  []byte
	closeOnce sync.Once
}

func startKCP(
	out chan<- *packetBuffer, onData func([]byte), epochHdr [epochHdrLen]byte, sndWnd int,
) (*kcpRuntime, error) {
	return startKCPAcks(out, nil, onData, epochHdr, sndWnd)
}

// startKCP with the packets that only acknowledge the peer queued on acks,
// apart from the data
func startKCPAcks(
	out, acks chan<- *packetBuffer, onData func([]byte), epochHdr [epochHdrLen]byte, sndWnd int,
) (*kcpRuntime, error) {
	c := newKCPConn(out, inboundQueueSize, epochHdr)
	c.acks = acks
	if sndWnd <= 0 {
		sndWnd = kcpSndWnd
	}
	if acks != nil {
		sndWnd = min(sndWnd, kcp.DefaultWindow)
		c.maxUnsent.Store(1)
	}
	sess := kcp.New(c, kcp.Config{
		Conv: kcpConvID, MTU: kcpMTU, Interval: kcpInterval, SendWindow: sndWnd, ReceiveWindow: kcpRcvWnd,
	})

	rt := &kcpRuntime{
		conn:     c,
		sess:     sess,
		readDone: make(chan struct{}),
	}

	go rt.readLoop(onData)

	return rt, nil
}

func (r *kcpRuntime) readLoop(onData func([]byte)) {
	defer close(r.readDone)

	var hdr [kcpLenPrefix]byte
	for {
		if _, err := io.ReadFull(r.sess, hdr[:]); err != nil {
			return
		}
		size := binary.BigEndian.Uint32(hdr[:])
		if size == 0 {
			continue
		}
		if size > kcpMaxMessage {
			return
		}
		payload := make([]byte, size)
		if _, err := io.ReadFull(r.sess, payload); err != nil {
			return
		}
		if onData != nil {
			onData(payload)
		}
	}
}

// hands a wire payload (already reassembled out of VP8 RTP) to KCP
func (r *kcpRuntime) deliver(payload []byte) {
	r.conn.deliver(payload)
}

// the round trip KCP measures, zero before the first answer
func (r *kcpRuntime) trip() time.Duration {
	return r.sess.RoundTrip()
}

// re-points the outgoing frame header so subsequent KCP packets are addressed
// to a specific destination epoch
func (r *kcpRuntime) setHeader(hdr [epochHdrLen]byte) {
	r.conn.setHeader(hdr)
}

func (r *kcpRuntime) send(msg []byte) error {
	if len(msg) > kcpMaxMessage {
		return ErrKCPMessageTooLarge
	}

	r.writeMu.Lock()
	defer r.writeMu.Unlock()

	need := kcpLenPrefix + len(msg)
	if cap(r.writeBuf) < need {
		r.writeBuf = make([]byte, need)
	}
	buf := r.writeBuf[:need]
	binary.BigEndian.PutUint32(buf[:kcpLenPrefix], uint32(len(msg)))
	copy(buf[kcpLenPrefix:], msg)

	if err := r.conn.awaitWriter(); err != nil {
		return fmt.Errorf("kcp write framed message: %w", err)
	}
	if _, err := r.sess.Write(buf); err != nil {
		return fmt.Errorf("kcp write framed message: %w", err)
	}
	return nil
}

func (r *kcpRuntime) close() {
	r.closeOnce.Do(func() {
		_ = r.sess.Close()
		_ = r.conn.Close()
	})
}

// owns one KCP session together with the outbound queue that carries its
// packets
type kcpPlane struct {
	out chan *packetBuffer
	// queues what only acknowledges the peer on a data plane, nil on the
	// control plane (
	acks   chan *packetBuffer
	onData func([]byte)
	// the KCP send window its sessions run with; 0 takes this host's profile
	sndWnd int

	lifecycleMu sync.Mutex
	closed      bool

	mu   sync.RWMutex
	rt   *kcpRuntime
	once sync.Once
}

func newKCPPlane(queueSize int, onData func([]byte)) *kcpPlane {
	return &kcpPlane{out: make(chan *packetBuffer, queueSize), onData: onData}
}

// a plane whose runtimes queue what only acknowledges the peer on acks, for the
// data lane to write ahead of the data
func newDataPlane(queueSize int, onData func([]byte)) *kcpPlane {
	p := newKCPPlane(queueSize, onData)
	p.acks = make(chan *packetBuffer, ackQueueSize)
	return p
}

// returns the live runtime, or nil when the plane has not started (or is
// mid-restart)
func (p *kcpPlane) get() *kcpRuntime {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.rt
}

func (p *kcpPlane) set(rt *kcpRuntime) {
	p.mu.Lock()
	p.rt = rt
	p.mu.Unlock()
}

// brings the plane up exactly once however many times Connect runs
func (p *kcpPlane) start(hdr [epochHdrLen]byte) (bool, error) {
	var (
		started bool
		err     error
	)

	p.lifecycleMu.Lock()
	defer p.lifecycleMu.Unlock()

	p.once.Do(func() {
		if p.closed {
			return
		}
		var rt *kcpRuntime
		rt, err = startKCPAcks(p.out, p.acks, p.onData, hdr, p.sndWnd)
		if err != nil {
			return
		}
		p.set(rt)
		started = true
	})

	return started, err
}

// drops queued packets and replaces the KCP state machine with a fresh one
// stamped with hdr
func (p *kcpPlane) restart(hdr [epochHdrLen]byte) {
	p.lifecycleMu.Lock()
	defer p.lifecycleMu.Unlock()

	if p.closed {
		return
	}

	p.drain()

	p.mu.Lock()
	old := p.rt
	p.rt = nil
	p.mu.Unlock()

	if old != nil {
		old.close()
	}

	rt, err := startKCPAcks(p.out, p.acks, p.onData, hdr, p.sndWnd)
	if err != nil {
		return
	}
	p.set(rt)
}

// discards everything still queued for the paced writer
func (p *kcpPlane) drain() {
	for {
		select {
		case packet := <-p.out:
			packet.release()
		case packet := <-p.acks:
			packet.release()
		default:
			return
		}
	}
}

func (p *kcpPlane) close() {
	p.lifecycleMu.Lock()
	defer p.lifecycleMu.Unlock()

	p.closed = true

	if rt := p.get(); rt != nil {
		rt.close()
	}
}
