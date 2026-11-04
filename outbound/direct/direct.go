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

type settings struct {
	// Interface binds sockets to a network interface, so traffic leaves
	// through it whatever the routing table says (SO_BINDTODEVICE on
	// Linux, IP_BOUND_IF on macOS, IP_UNICAST_IF on Windows).
	Interface string `json:"interface"`
	// Mark sets SO_MARK on sockets, for policy routing (Linux only).
	Mark uint32 `json:"mark"`
}

type outbound struct {
	d  net.Dialer
	lc net.ListenConfig
}

func New(raw json.RawMessage) (crossloom.Outbound, error) {
	var s settings
	if err := crossloom.DecodeSettings(raw, &s); err != nil {
		return nil, err
	}
	control, err := socketControl(s)
	if err != nil {
		return nil, err
	}
	o := &outbound{}
	o.d.Control, o.lc.Control = control, control
	return o, nil
}

func (o *outbound) Close() error { return nil }

func (o *outbound) DialTCP(ctx context.Context, m *crossloom.Metadata) (net.Conn, error) {
	return o.d.DialContext(ctx, "tcp", m.Dest.String())
}

// ListenUDP opens one unconnected socket for the association. Domain
// destinations are resolved once per association; replies from an
// address a domain resolved to are reported with that domain.
func (o *outbound) ListenUDP(ctx context.Context, m *crossloom.Metadata) (crossloom.PacketConn, error) {
	pc, err := o.lc.ListenPacket(ctx, "udp", ":0")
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
