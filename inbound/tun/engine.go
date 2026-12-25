package tun

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/netip"
	"os"
	"sync"
	"time"

	"github.com/crossloom/crossloom/pkg/crossloom"
)

// what a stack hands over. both are called in their own goroutine
type flows struct {
	tcp func(src, dst netip.AddrPort, r tcpRequest)
	udp func(src, dst netip.AddrPort, c net.Conn)
}

// a tcp connection whose handshake waits for Accept or Reject
type tcpRequest interface {
	Accept() (net.Conn, error)
	Reject() // sends a rst
}

type engine struct {
	stack      io.Closer // closes the device too
	udpTimeout time.Duration
	fake       *pool
	fakeIP     *fakeIPSettings
	sniff      time.Duration // 0 when off
	cancel     context.CancelFunc
	workers    sync.WaitGroup
}

func start(ctx context.Context, dev device, h crossloom.Handler, s settings) (*engine, error) {
	ctx, cancel := context.WithCancel(ctx)
	e := &engine{udpTimeout: durationOf(*s.UDPTimeout), cancel: cancel}
	if f := s.FakeIP; f != nil {
		e.fake, e.fakeIP = newPool(f.IPv4, f.IPv6), f
	}
	if s.Sniff != nil {
		e.sniff = durationOf(s.Sniff.Timeout)
	}
	f := flows{
		tcp: func(src, dst netip.AddrPort, r tcpRequest) {
			e.workers.Go(func() { e.handleTCP(ctx, src, dst, r, h) })
		},
		udp: func(src, dst netip.AddrPort, c net.Conn) {
			e.workers.Go(func() { e.handleUDP(ctx, src, dst, c, h) })
		},
	}
	var err error
	switch s.Stack.Type {
	case "gvisor":
		e.stack, err = startGvisor(dev, s.MTU, f)
	case "croll":
		e.stack, err = startCroll(dev, s.MTU, s.croll, f)
	}
	if err != nil {
		cancel()
		return nil, err
	}
	return e, nil
}

func (e *engine) close() error {
	e.cancel()
	err := e.stack.Close()
	e.workers.Wait()
	return err
}

func (e *engine) handleTCP(ctx context.Context, src, dst netip.AddrPort, r tcpRequest, h crossloom.Handler) {
	m := &crossloom.Metadata{Source: src, Dest: crossloom.AddrFromAddrPort(dst)}
	if e.fake != nil {
		if dst.Addr() == e.fakeIP.DNS.Addr() {
			// dns over tcp is not served from the pool: refuse,
			// and the client stays on udp
			r.Reject()
			return
		}
		if e.fake.contains(dst.Addr()) {
			domain, release, ok := e.fake.resolve(dst.Addr())
			if !ok {
				// the mapping is gone (restart or reuse): the
				// real destination is unknown
				r.Reject()
				return
			}
			defer release()
			m.Dest = crossloom.Addr{Domain: domain, Port: dst.Port()}
		}
	}
	c := &tcpConn{req: r}
	if e.sniff > 0 && m.Dest.Domain == "" {
		// sniffing needs the first bytes from the client, so the
		// handshake completes before the outbound connects; a refused
		// destination then sees a close, not a reset
		if err := c.Reply(nil); err != nil {
			return
		}
		conn, domain := sniff(c.Conn, e.sniff)
		if domain != "" {
			m.Dest = crossloom.Addr{Domain: domain, Port: dst.Port()}
		}
		h.HandleTCP(ctx, &sniffedConn{replayConn: conn.(*replayConn)}, m)
		return
	}
	// the handshake finishes only after the outbound connects, so a
	// refused destination gets a rst
	h.HandleTCP(ctx, c, m)
}

// already established: the reply from the core matters only as a failure,
// which closes it
type sniffedConn struct{ *replayConn }

func (c *sniffedConn) Reply(err error) error {
	if err != nil {
		return c.Close()
	}
	return nil
}

// completes the handshake when the core replies; the core does not touch it
// before that
type tcpConn struct {
	net.Conn
	req  tcpRequest
	done bool
}

func (c *tcpConn) Reply(err error) error {
	if c.done {
		return nil
	}
	c.done = true
	if err != nil {
		c.req.Reject()
		return nil
	}
	conn, err := c.req.Accept()
	if err != nil {
		return fmt.Errorf("tun: %w", err)
	}
	c.Conn = conn
	return nil
}

func (c *tcpConn) CloseWrite() error {
	if cw, ok := c.Conn.(interface{ CloseWrite() error }); ok {
		return cw.CloseWrite()
	}
	return nil
}

func (c *tcpConn) Close() error {
	if c.Conn == nil {
		if !c.done {
			c.done = true
			c.req.Reject()
		}
		return nil
	}
	return c.Conn.Close()
}

func (e *engine) handleUDP(ctx context.Context, src, dst netip.AddrPort, conn net.Conn, h crossloom.Handler) {
	c := &udpConn{conn: conn, dest: crossloom.AddrFromAddrPort(dst), timeout: e.udpTimeout}
	m := &crossloom.Metadata{Source: src, Dest: c.dest}
	if e.fake != nil {
		if dst == e.fakeIP.DNS {
			e.serveDNS(ctx, c, m, h)
			return
		}
		if e.fake.contains(dst.Addr()) {
			domain, release, ok := e.fake.resolve(dst.Addr())
			if !ok {
				c.Close()
				return
			}
			defer release()
			c.dest = crossloom.Addr{Domain: domain, Port: dst.Port()}
			m.Dest = c.dest
		}
	}
	h.HandleUDP(ctx, c, m)
}

// a and aaaa come from the pool; the rest goes upstream through the core, or
// gets notimp without one
func (e *engine) serveDNS(ctx context.Context, c *udpConn, m *crossloom.Metadata, h crossloom.Handler) {
	d := &dnsConn{udpConn: c, e: e, upstream: e.fakeIP.Upstream.IsValid()}
	if d.upstream {
		c.dest = e.fakeIP.Upstream
		m.Dest = e.fakeIP.Upstream
		h.HandleUDP(ctx, d, m)
		return
	}
	defer c.Close()
	buf := make([]byte, 1<<16)
	for {
		if _, _, err := d.ReadPacket(buf); err != nil {
			return
		}
	}
}

type dnsConn struct {
	*udpConn
	e        *engine
	upstream bool
}

func (d *dnsConn) ReadPacket(p []byte) (int, crossloom.Addr, error) {
	for {
		n, dest, err := d.udpConn.ReadPacket(p)
		if err != nil {
			return 0, crossloom.Addr{}, err
		}
		query := p[:n]
		q, ok := parseQuery(query)
		if !ok {
			continue
		}
		ttl := uint32(durationOf(d.e.fakeIP.TTL).Seconds())
		var resp []byte
		switch {
		case q.qtype == typeA || q.qtype == typeAAAA:
			name := hostName(q.name)
			v4, v6, ok := d.e.fake.lookup(name)
			switch {
			case name == "" || !ok:
				resp = answer(query, q, rcodeServFail, 0)
			case q.qtype == typeA && v4.IsValid():
				resp = answer(query, q, 0, ttl, v4)
			case q.qtype == typeAAAA && v6.IsValid():
				resp = answer(query, q, 0, ttl, v6)
			default:
				resp = answer(query, q, 0, ttl) // no address of this family
			}
		case d.upstream:
			return n, dest, nil
		default:
			resp = answer(query, q, rcodeNotImp, 0)
		}
		if _, err := d.conn.Write(resp); err != nil {
			return 0, crossloom.Addr{}, err
		}
	}
}

// one flow: fixed source and destination
type udpConn struct {
	conn    net.Conn
	dest    crossloom.Addr
	timeout time.Duration
}

func (c *udpConn) ReadPacket(p []byte) (int, crossloom.Addr, error) {
	if c.timeout > 0 {
		c.conn.SetReadDeadline(time.Now().Add(c.timeout))
	}
	n, err := c.conn.Read(p)
	if errors.Is(err, os.ErrDeadlineExceeded) {
		err = io.EOF // an idle flow ends normally
	}
	if err != nil {
		return 0, crossloom.Addr{}, err
	}
	return n, c.dest, nil
}

// the flow has a single peer, so replies always look like they come from the
// original destination
func (c *udpConn) WritePacket(p []byte, _ crossloom.Addr) (int, error) {
	return c.conn.Write(p)
}

func (c *udpConn) Close() error { return c.conn.Close() }
