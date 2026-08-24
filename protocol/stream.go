package protocol

import (
	"bufio"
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

// CloseWrite half-closes the stream if the transport supports it.
func (c *Conn) CloseWrite() error {
	if cw, ok := c.Conn.(interface{ CloseWrite() error }); ok {
		return cw.CloseWrite()
	}
	return nil
}

// PacketConn carries UDP frames over a stream.
type PacketConn struct {
	conn net.Conn
	r    interface{ Read([]byte) (int, error) }
	rbuf []byte
	mu   sync.Mutex
	wbuf []byte
}

// NewPacketConn frames datagrams over c, reading through r. ReadPacket is
// not safe for concurrent use; WritePacket is.
func NewPacketConn(c net.Conn, r interface{ Read([]byte) (int, error) }) *PacketConn {
	return &PacketConn{conn: c, r: r}
}

func (p *PacketConn) ReadPacket(b []byte) (int, crossloom.Addr, error) {
	if p.rbuf == nil {
		p.rbuf = make([]byte, MaxFrame)
	}
	a, payload, err := ReadFrame(p.r, p.rbuf)
	if err != nil {
		return 0, crossloom.Addr{}, err
	}
	if len(payload) > len(b) {
		return 0, crossloom.Addr{}, ErrMalformed
	}
	return copy(b, payload), a, nil
}

func (p *PacketConn) WritePacket(b []byte, a crossloom.Addr) (int, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	frame, err := AppendFrame(p.wbuf[:0], a, b)
	if err != nil {
		return 0, err
	}
	p.wbuf = frame
	if _, err := p.conn.Write(frame); err != nil {
		return 0, err
	}
	return len(b), nil
}

func (p *PacketConn) Close() error { return p.conn.Close() }
