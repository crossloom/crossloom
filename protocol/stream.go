package protocol

import (
	"bufio"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"sync"

	"github.com/crossloom/crossloom/pkg/crossloom"
)

// Conn is a stream whose reads go through a buffered reader that may hold
// bytes already read past a request.
type Conn struct {
	net.Conn
	R *bufio.Reader
}

func (c *Conn) Read(p []byte) (int, error) { return c.R.Read(p) }

// UnwrapRead implements crossloom.Unwrapper.
func (c *Conn) UnwrapRead() net.Conn {
	if c.R.Buffered() > 0 {
		return nil
	}
	return c.Conn
}

// UnwrapWrite implements crossloom.Unwrapper.
func (c *Conn) UnwrapWrite() net.Conn { return c.Conn }

// CloseWrite half-closes the stream if the transport supports it.
func (c *Conn) CloseWrite() error {
	if cw, ok := c.Conn.(interface{ CloseWrite() error }); ok {
		return cw.CloseWrite()
	}
	return nil
}

// PacketConn carries UDP frames over a stream.
//
// Writes do not wait for the stream: WritePacket queues the frame and a
// flusher writes everything queued in one call, so a busy association
// costs one write per batch instead of one per datagram. Reads take as
// many frames as one read returns.
type PacketConn struct {
	conn net.Conn
	r    io.Reader

	rbuf   []byte
	rs, re int // unread frames are rbuf[rs:re]

	mu       sync.Mutex
	room     sync.Cond // signalled when queued frames are taken or writing fails
	wbuf     []byte    // frames waiting for the flusher
	spare    []byte
	flushing bool
	werr     error
}

const (
	// readBuffer is the initial read buffer; it grows to fit larger frames.
	readBuffer = 16 << 10
	// writeBacklog is how many queued bytes make WritePacket wait for the
	// stream, the same back-pressure a direct write would give.
	writeBacklog = 256 << 10
)

// NewPacketConn frames datagrams over c, reading through r. ReadPacket is
// not safe for concurrent use; WritePacket is.
func NewPacketConn(c net.Conn, r io.Reader) *PacketConn {
	p := &PacketConn{conn: c, r: r}
	p.room.L = &p.mu
	return p
}

func (p *PacketConn) ReadPacket(b []byte) (int, crossloom.Addr, error) {
	for {
		if have := p.re - p.rs; have >= 2 {
			n := int(binary.BigEndian.Uint16(p.rbuf[p.rs:]))
			if have >= 2+n {
				frame := p.rbuf[p.rs+2 : p.rs+2+n]
				p.rs += 2 + n
				a, payload, err := ParseAddr(frame)
				switch {
				case err != nil:
					return 0, crossloom.Addr{}, err
				case !a.IsValid():
					return 0, crossloom.Addr{}, fmt.Errorf("%w: frame without address", ErrMalformed)
				case len(payload) > len(b):
					return 0, crossloom.Addr{}, io.ErrShortBuffer
				}
				return copy(b, payload), a, nil
			}
		}
		if err := p.fill(); err != nil {
			return 0, crossloom.Addr{}, err
		}
	}
}

// fill reads more of the stream after the unread bytes.
func (p *PacketConn) fill() error {
	if p.rbuf == nil {
		p.rbuf = make([]byte, readBuffer)
	}
	if p.rs == p.re {
		p.rs, p.re = 0, 0
	}
	if p.re == len(p.rbuf) {
		if p.rs > 0 {
			p.re = copy(p.rbuf, p.rbuf[p.rs:p.re])
			p.rs = 0
		} else {
			// One frame fills the buffer: make room for the largest.
			grown := make([]byte, 2+MaxFrame)
			p.re = copy(grown, p.rbuf[:p.re])
			p.rbuf = grown
		}
	}
	n, err := p.r.Read(p.rbuf[p.re:])
	p.re += n
	if n > 0 {
		return nil
	}
	if err == io.EOF && p.rs != p.re {
		return io.ErrUnexpectedEOF
	}
	if err == nil {
		return io.ErrNoProgress
	}
	return err
}

func (p *PacketConn) WritePacket(b []byte, a crossloom.Addr) (int, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for p.werr == nil && len(p.wbuf) >= writeBacklog {
		p.room.Wait()
	}
	if p.werr != nil {
		return 0, p.werr
	}
	queued, err := AppendFrame(p.wbuf, a, b)
	if err != nil {
		return 0, err
	}
	p.wbuf = queued
	if !p.flushing {
		p.flushing = true
		go p.flush()
	}
	return len(b), nil
}

// flush writes queued frames until none are left.
func (p *PacketConn) flush() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for len(p.wbuf) > 0 && p.werr == nil {
		batch := p.wbuf
		p.wbuf = p.spare[:0]
		p.room.Broadcast()
		p.mu.Unlock()
		_, err := p.conn.Write(batch)
		p.mu.Lock()
		p.spare = batch
		p.werr = err
	}
	p.flushing = false
	p.room.Broadcast()
}

func (p *PacketConn) Close() error { return p.conn.Close() }
