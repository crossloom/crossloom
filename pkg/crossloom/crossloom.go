// Package crossloom is the interface between the core and its modules.
//
// A module is an inbound, an outbound or a transport. Modules register
// themselves from an init function and are linked into the binary with
// build tags.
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

// Errors the core reports to inbounds through Replier.Reply. Modules may
// wrap them; compare with errors.Is.
var (
	// ErrUnauthorized means the presented key matches no user.
	ErrUnauthorized = errors.New("unauthorized")
	// ErrNoRoute means no route matched the connection.
	ErrNoRoute = errors.New("no route")
	// ErrRejected means the selected outbound refuses all connections.
	ErrRejected = errors.New("rejected")
)

// Network is the transport-layer protocol of a connection.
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

// Addr is a destination: either an IP or a domain name, and a port.
// The zero Addr means "no address".
type Addr struct {
	IP     netip.Addr
	Domain string
	Port   uint16
}

// IsValid reports whether a has exactly one of IP and Domain and a
// nonzero port.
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

// AddrFromAddrPort converts ap, unmapping IPv4-mapped IPv6 addresses.
func AddrFromAddrPort(ap netip.AddrPort) Addr {
	return Addr{IP: ap.Addr().Unmap(), Port: ap.Port()}
}

// ParseAddr parses "host:port". A host that parses as an IP becomes an IP
// address; anything else is a domain name.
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

// Metadata describes a connection. Inbounds fill Network, Source, Dest and
// Key; the core fills Inbound and User before routing.
type Metadata struct {
	Inbound string
	Network Network
	Source  netip.AddrPort
	Dest    Addr
	// Key is the credential the client presented, if the inbound carries
	// one. The core resolves it to User and clears it.
	Key  string
	User string
}

// Replier is implemented by inbound connections whose protocol reports the
// outcome of opening the connection (a SOCKS reply, an HTTP status). The
// core calls Reply exactly once: with nil after the outbound connection is
// established, or with the error that stopped it.
type Replier interface {
	Reply(err error) error
}

// Unwrapper is implemented by connections that pass bytes through to
// another connection unchanged once set up: a SOCKS stream after its
// reply, a protocol stream after its status. It lets the core move data
// between two kernel sockets without copying it through user space. A
// connection that transforms bytes must not implement it.
type Unwrapper interface {
	// UnwrapRead returns the connection the remaining input comes from,
	// or nil while this one still holds bytes of its own. Only the
	// reading goroutine calls it.
	UnwrapRead() net.Conn
	// UnwrapWrite returns the connection writes go to.
	UnwrapWrite() net.Conn
}

// PacketConn carries UDP datagrams. ReadPacket returns the destination of
// a datagram on the inbound side and its source on the outbound side;
// WritePacket takes the reverse. WritePacket must be safe for concurrent
// use. Close unblocks ReadPacket.
type PacketConn interface {
	ReadPacket(p []byte) (n int, addr Addr, err error)
	WritePacket(p []byte, addr Addr) (n int, err error)
	Close() error
}

// Handler receives connections from inbounds. Both methods block until
// the connection is finished and close the connection they are given.
type Handler interface {
	HandleTCP(ctx context.Context, conn net.Conn, m *Metadata)
	HandleUDP(ctx context.Context, conn PacketConn, m *Metadata)
}

// Inbound accepts local connections. Start binds and returns; Close stops
// accepting. Whether Close ends connections already handed to the core is
// up to the module and is documented by it.
type Inbound interface {
	Start(ctx context.Context, h Handler) error
	Close() error
}

// Outbound opens connections to destinations. Close releases resources of
// the outbound itself and does not end connections it already opened.
type Outbound interface {
	DialTCP(ctx context.Context, m *Metadata) (net.Conn, error)
	ListenUDP(ctx context.Context, m *Metadata) (PacketConn, error)
	Close() error
}

// Dialer is the client side of a transport. Dial returns a reliable,
// ordered byte stream to the peer. If the stream supports half-close it
// implements CloseWrite() error.
type Dialer interface {
	Dial(ctx context.Context) (net.Conn, error)
	Close() error
}

// Listener is the server side of a transport. Building one has no side
// effects; Listen binds it and is called once before Accept. Accept
// returns streams with the same guarantees as Dialer.Dial; Close unblocks
// Accept.
type Listener interface {
	Listen() error
	Accept() (net.Conn, error)
	Close() error
}
