// Package direct connects to destinations from this host using the system
// resolver. It applies no filtering: any address the host can reach,
// including loopback and private networks, is reachable through it.
package direct

import (
	"context"
	"encoding/json"
	"net"
	"net/netip"
	"sync"

	"github.com/crossloom/crossloom/pkg/crossloom"
)

func init() { crossloom.RegisterOutbound("direct", New) }

type outbound struct{ d net.Dialer }

func New(raw json.RawMessage) (crossloom.Outbound, error) {
	var s struct{}
	if err := crossloom.DecodeSettings(raw, &s); err != nil {
		return nil, err
	}
	return &outbound{}, nil
}

func (o *outbound) Close() error { return nil }

func (o *outbound) DialTCP(ctx context.Context, m *crossloom.Metadata) (net.Conn, error) {
	return o.d.DialContext(ctx, "tcp", m.Dest.String())
}

// ListenUDP opens one unconnected socket for the association. Domain
// destinations are resolved once per association; replies from an
// address a domain resolved to are reported with that domain.
func (o *outbound) ListenUDP(ctx context.Context, m *crossloom.Metadata) (crossloom.PacketConn, error) {
	var lc net.ListenConfig
	pc, err := lc.ListenPacket(ctx, "udp", ":0")
	if err != nil {
		return nil, err
	}
	return &packetConn{conn: pc.(*net.UDPConn), resolved: map[string]netip.Addr{}, names: map[netip.AddrPort]string{}}, nil
}

type packetConn struct {
	conn     *net.UDPConn
	mu       sync.Mutex
	resolved map[string]netip.Addr
	names    map[netip.AddrPort]string
}

func (c *packetConn) ReadPacket(p []byte) (int, crossloom.Addr, error) {
	n, src, err := c.conn.ReadFromUDPAddrPort(p)
	if err != nil {
		return 0, crossloom.Addr{}, err
	}
	src = netip.AddrPortFrom(src.Addr().Unmap(), src.Port())
	c.mu.Lock()
	name := c.names[src]
	c.mu.Unlock()
	if name != "" {
		return n, crossloom.Addr{Domain: name, Port: src.Port()}, nil
	}
	return n, crossloom.AddrFromAddrPort(src), nil
}

func (c *packetConn) WritePacket(p []byte, a crossloom.Addr) (int, error) {
	ip := a.IP
	if a.Domain != "" {
		c.mu.Lock()
		ip = c.resolved[a.Domain]
		c.mu.Unlock()
		if !ip.IsValid() {
			ips, err := net.DefaultResolver.LookupNetIP(context.Background(), "ip", a.Domain)
			if err != nil {
				return 0, err
			}
			ip = ips[0].Unmap()
			c.mu.Lock()
			c.resolved[a.Domain] = ip
			c.names[netip.AddrPortFrom(ip, a.Port)] = a.Domain
			c.mu.Unlock()
		}
	}
	if ip.Is4() {
		// The socket is dual-stack; IPv4 goes out as IPv4-mapped.
		ip = netip.AddrFrom16(ip.As16())
	}
	return c.conn.WriteToUDPAddrPort(p, netip.AddrPortFrom(ip, a.Port))
}

func (c *packetConn) Close() error { return c.conn.Close() }
