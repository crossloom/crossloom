package socks

import (
	"bufio"
	"context"
	"errors"
	"net"
	"net/netip"
	"sync/atomic"

	"github.com/crossloom/crossloom/pkg/crossloom"
)

// associate serves UDP ASSOCIATE. The relay socket binds the address the
// client reached the TCP connection on. Datagrams are accepted only from
// the IP of the TCP connection. The request's address is used only for its
// port, and only when it names that IP or no IP (a client behind NAT names
// an address the server cannot see); otherwise the port of the first
// datagram is used. Fragmented datagrams (FRAG != 0) are
// dropped. The association ends when the TCP connection closes.
func associate(ctx context.Context, c *net.TCPConn, r *bufio.Reader, expect crossloom.Addr, m *crossloom.Metadata, h crossloom.Handler) {
	defer c.Close()
	local := unmap(c.LocalAddr().(*net.TCPAddr).AddrPort()).Addr()
	u, err := net.ListenUDP("udp", net.UDPAddrFromAddrPort(netip.AddrPortFrom(local, 0)))
	if err != nil {
		writeReply(c, replyCode(err), netip.AddrPort{})
		return
	}
	pc := &packetConn{conn: u, client: m.Source.Addr()}
	if expect.Domain == "" && (!expect.IP.IsValid() || expect.IP.IsUnspecified() || expect.IP == pc.client) {
		pc.port.Store(uint32(expect.Port))
	}
	if err := writeReply(c, repSucceeded, unmap(u.LocalAddr().(*net.UDPAddr).AddrPort())); err != nil {
		u.Close()
		return
	}
	go func() {
		// Anything read here is a protocol error or the end of the
		// connection; either ends the association.
		_, _ = r.ReadByte()
		u.Close()
	}()
	m.Dest = crossloom.Addr{}
	h.HandleUDP(ctx, pc, m)
}

var errNoPort = errors.New("socks: client UDP port not yet known")

type packetConn struct {
	conn   *net.UDPConn
	client netip.Addr
	port   atomic.Uint32
	buf    [65535]byte
}

func (p *packetConn) ReadPacket(b []byte) (int, crossloom.Addr, error) {
	for {
		n, src, err := p.conn.ReadFromUDPAddrPort(p.buf[:])
		if err != nil {
			return 0, crossloom.Addr{}, err
		}
		src = unmap(src)
		port := uint16(p.port.Load())
		if src.Addr() != p.client || port != 0 && src.Port() != port {
			continue
		}
		d := p.buf[:n]
		if len(d) < 4 || d[0] != 0 || d[1] != 0 || d[2] != 0 {
			continue
		}
		dest, payload, ok := parseAddr(d[3], d[4:])
		if !ok || !dest.IsValid() || len(payload) > len(b) {
			continue
		}
		if port == 0 {
			p.port.CompareAndSwap(0, uint32(src.Port()))
		}
		return copy(b, payload), dest, nil
	}
}

func parseAddr(atyp byte, b []byte) (crossloom.Addr, []byte, bool) {
	var n int
	switch atyp {
	case atypIPv4:
		n = 4
	case atypIPv6:
		n = 16
	case atypDomain:
		if len(b) == 0 || b[0] == 0 {
			return crossloom.Addr{}, nil, false
		}
		n, b = int(b[0]), b[1:]
	default:
		return crossloom.Addr{}, nil, false
	}
	if len(b) < n+2 {
		return crossloom.Addr{}, nil, false
	}
	return decodeAddr(atyp, b[:n+2]), b[n+2:], true
}

func (p *packetConn) WritePacket(b []byte, src crossloom.Addr) (int, error) {
	port := uint16(p.port.Load())
	if port == 0 {
		return 0, errNoPort
	}
	d := appendAddr(make([]byte, 3, 3+1+1+255+2+len(b)), src)
	d = append(d, b...)
	if _, err := p.conn.WriteToUDPAddrPort(d, netip.AddrPortFrom(p.client, port)); err != nil {
		return 0, err
	}
	return len(b), nil
}

func (p *packetConn) Close() error { return p.conn.Close() }
