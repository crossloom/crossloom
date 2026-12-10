// interface between the core and its modules: inbounds, outbounds and
// transports. modules register in init and are linked in with build tags
package crossloom

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"strconv"
	"strings"
)

// what the core reports through Replier.Reply; compare with errors.Is
var (
	// the key matches no user
	ErrUnauthorized = errors.New("unauthorized")
	// no route matched
	ErrNoRoute = errors.New("no route")
	// the outbound refuses everything
	ErrRejected = errors.New("rejected")
)

type Network uint8

const (
	TCP Network = 1
	UDP Network = 2
)

func (n Network) String() string {
	switch n {
	case TCP:
		return "tcp"
	case UDP:
		return "udp"
	}
	return "network(" + strconv.Itoa(int(n)) + ")"
}

func (n Network) MarshalText() ([]byte, error) {
	if n != TCP && n != UDP {
		return nil, fmt.Errorf("invalid network %d", n)
	}
	return []byte(n.String()), nil
}

func (n *Network) UnmarshalText(b []byte) error {
	switch string(b) {
	case "tcp":
		*n = TCP
	case "udp":
		*n = UDP
	default:
		return fmt.Errorf("network must be tcp or udp, got %q", b)
	}
	return nil
}

// ip or domain, plus port. the zero value means no address
type Addr struct {
	IP     netip.Addr
	Domain string
	Port   uint16
}

// exactly one of IP and Domain, and a nonzero port
func (a Addr) IsValid() bool {
	return a.Port != 0 && a.IP.IsValid() != (a.Domain != "")
}

func (a Addr) String() string {
	if a.IP.IsValid() {
		return netip.AddrPortFrom(a.IP, a.Port).String()
	}
	return net.JoinHostPort(a.Domain, strconv.Itoa(int(a.Port)))
}

func (a Addr) MarshalText() ([]byte, error) {
	if a == (Addr{}) {
		return nil, nil
	}
	return []byte(a.String()), nil
}

func (a *Addr) UnmarshalText(b []byte) error {
	if len(b) == 0 {
		*a = Addr{}
		return nil
	}
	v, err := ParseAddr(string(b))
	*a = v
	return err
}

// unmaps ipv4-mapped ipv6
func AddrFromAddrPort(ap netip.AddrPort) Addr {
	return Addr{IP: ap.Addr().Unmap(), Port: ap.Port()}
}

// "host:port"; a host that is not an ip is a domain
func ParseAddr(s string) (Addr, error) {
	host, port, err := net.SplitHostPort(s)
	if err != nil {
		return Addr{}, err
	}
	p, err := strconv.ParseUint(port, 10, 16)
	if err != nil || p == 0 {
		return Addr{}, fmt.Errorf("invalid port in %q", s)
	}
	a := Addr{Port: uint16(p)}
	if ip, err := netip.ParseAddr(host); err == nil {
		if ip.Zone() != "" {
			return Addr{}, fmt.Errorf("zoned address in %q", s)
		}
		a.IP = ip.Unmap()
		return a, nil
	}
	if host == "" || len(host) > 255 || strings.ContainsAny(host, "\x00/ ") {
		return Addr{}, fmt.Errorf("invalid host in %q", s)
	}
	a.Domain = host
	return a, nil
}

// inbounds fill Network, Source, Dest and Key; the core fills Inbound and User
// before routing
type Metadata struct {
	Inbound string
	Network Network
	Source  netip.AddrPort
	Dest    Addr
	// what the client presented; the core resolves it to User and clears
	// it
	Key  string
	User string
}

// for inbounds that tell the client how the connect went (socks reply, http
// status). called once: nil when the outbound is connected, else the error
// that stopped it
type Replier interface {
	Reply(err error) error
}

// a conn that passes bytes through unchanged once set up, so the core can
// splice between the sockets behind it. a conn that transforms bytes must not
// implement it
type Unwrapper interface {
	// nil while the wrapper still holds bytes of its own; only the reader
	// calls it
	UnwrapRead() net.Conn
	UnwrapWrite() net.Conn
}

// ReadPacket returns the destination on the inbound side and the source on the
// outbound side; WritePacket takes the reverse and must be safe for concurrent
// use. Close unblocks ReadPacket
type PacketConn interface {
	ReadPacket(p []byte) (n int, addr Addr, err error)
	WritePacket(p []byte, addr Addr) (n int, err error)
	Close() error
}

// both methods block until the connection is done, and close it
type Handler interface {
	HandleTCP(ctx context.Context, conn net.Conn, m *Metadata)
	HandleUDP(ctx context.Context, conn PacketConn, m *Metadata)
}

// Start binds and returns; Close stops accepting
type Inbound interface {
	Start(ctx context.Context, h Handler) error
	Close() error
}

// Close does not end connections already opened
type Outbound interface {
	DialTCP(ctx context.Context, m *Metadata) (net.Conn, error)
	ListenUDP(ctx context.Context, m *Metadata) (PacketConn, error)
	Close() error
}

// client side of a transport: a reliable ordered stream. if it can half-close,
// it implements CloseWrite() error
type Dialer interface {
	Dial(ctx context.Context) (net.Conn, error)
	Close() error
}

// server side of a transport. building one has no side effects: Listen binds,
// once, before Accept. Close unblocks Accept
type Listener interface {
	Listen() error
	Accept() (net.Conn, error)
	Close() error
}
