// tun inbound: ip packets from a tun device end in a userspace stack, gvisor
// netstack or croll. fake_ip, sniff and system are optional, each on only
// with its own settings
package tun

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"sync"
	"time"

	"github.com/crossloom/crossloom/pkg/crossloom"
)

func init() {
	crossloom.RegisterInbound("tun", New)
}

type settings struct {
	// device to create or attach to
	Name string `json:"name"`
	// an already opened device, e.g. from android VpnService or a parent
	// process
	FD  *int   `json:"fd"`
	MTU uint32 `json:"mtu"`
	// idle time after which a udp flow closes; 0 keeps it until the
	// inbound closes
	UDPTimeout *crossloom.Duration `json:"udp_timeout"`
	// userspace stack: gvisor or croll
	Stack crossloom.Spec `json:"stack"`

	FakeIP *fakeIPSettings `json:"fake_ip"`
	Sniff  *sniffSettings  `json:"sniff"`
	System *systemSettings `json:"system"`

	croll *crollSettings
}

type crollSettings struct {
	// limits of the per-connection tcp buffers, 4 KiB..1 GiB
	RecvBuffer int `json:"recv_buffer"`
	SendBuffer int `json:"send_buffer"`
	// cubic or reno
	Congestion string `json:"congestion"`
}

type fakeIPSettings struct {
	// address inside the tunnel that answers queries; point the system
	// resolver at it
	DNS netip.AddrPort `json:"dns"`
	// pools, at least one. a domain has the same offset in both
	IPv4 netip.Prefix `json:"ipv4"`
	IPv6 netip.Prefix `json:"ipv6"`
	// ttl in answers
	TTL crossloom.Duration `json:"ttl"`
	// gets queries other than a and aaaa, through the core; without it
	// they get notimp
	Upstream crossloom.Addr `json:"upstream"`
}

type sniffSettings struct {
	// wait for the first bytes from the client; server-first protocols
	// wait this long
	Timeout crossloom.Duration `json:"timeout"`
}

type systemSettings struct {
	// addresses of the device
	Address []netip.Prefix `json:"address"`
	// destinations sent into the device
	Routes []netip.Prefix `json:"routes"`
	// destinations kept on the route they had, typically the server
	Exclude []netip.Prefix `json:"exclude"`
	// linux: Routes go into Table, found by a rule at Priority; Exclude
	// rules sit just before it. sockets with ExcludeMark (see the direct
	// outbound) skip the device too
	Table       uint32 `json:"table"`
	Priority    uint32 `json:"priority"`
	ExcludeMark uint32 `json:"exclude_mark"`
}

type inbound struct {
	s settings

	mu      sync.Mutex
	eng     *engine
	cleanup func() error
	closed  bool
}

// only validates; Start opens the device
func New(raw json.RawMessage) (crossloom.Inbound, error) {
	var s settings
	if err := crossloom.DecodeSettings(raw, &s); err != nil {
		return nil, fmt.Errorf("tun: %w", err)
	}
	if err := s.check(); err != nil {
		return nil, fmt.Errorf("tun: %w", err)
	}
	return &inbound{s: s}, nil
}

func (s *settings) check() error {
	switch {
	case (s.Name == "") == (s.FD == nil):
		return errors.New("exactly one of name and fd is required")
	case s.FD != nil && *s.FD < 0:
		return errors.New("fd must not be negative")
	case s.Name != "" && !canCreate:
		return errors.New("name is not supported on this system, use fd")
	case s.FD != nil && !canOpenFD:
		return errors.New("fd is not supported on this system, use name")
	case s.MTU == 0:
		return errors.New("mtu is required")
	case s.UDPTimeout == nil:
		return errors.New("udp_timeout is required")
	}
	if err := s.checkStack(); err != nil {
		return fmt.Errorf("stack: %w", err)
	}
	if f := s.FakeIP; f != nil {
		switch {
		case !f.DNS.IsValid():
			return errors.New("fake_ip.dns is required")
		case !f.IPv4.IsValid() && !f.IPv6.IsValid():
			return errors.New("fake_ip needs ipv4, ipv6 or both")
		case f.IPv4.IsValid() && !f.IPv4.Addr().Is4(), f.IPv6.IsValid() && !f.IPv6.Addr().Is6():
			return errors.New("fake_ip.ipv4 and fake_ip.ipv6 must be of their family")
		case f.IPv4.IsValid() && f.IPv4.Bits() > 30, f.IPv6.IsValid() && f.IPv6.Bits() > 126:
			return errors.New("fake_ip pool is too small")
		case f.IPv4.Contains(f.DNS.Addr()), f.IPv6.Contains(f.DNS.Addr()):
			return errors.New("fake_ip.dns must be outside the pools")
		case f.TTL == 0:
			return errors.New("fake_ip.ttl is required")
		case f.Upstream != (crossloom.Addr{}) && !f.Upstream.IsValid():
			return errors.New("fake_ip.upstream must be host:port")
		}
	}
	if s.Sniff != nil && s.Sniff.Timeout == 0 {
		return errors.New("sniff.timeout is required")
	}
	if y := s.System; y != nil {
		if s.Name == "" {
			return errors.New("system needs name; a device passed as fd is configured by its owner")
		}
		if err := checkSystem(y); err != nil {
			return fmt.Errorf("system: %w", err)
		}
	}
	return nil
}

func (s *settings) checkStack() error {
	switch s.Stack.Type {
	case "gvisor":
		return crossloom.DecodeSettings(s.Stack.Settings, &struct{}{})
	case "croll":
		c := new(crollSettings)
		if err := crossloom.DecodeSettings(s.Stack.Settings, c); err != nil {
			return err
		}
		const minBuffer, maxBuffer = 4 << 10, 1 << 30
		switch {
		case s.MTU < 576 || s.MTU > 65535:
			return errors.New("croll needs mtu between 576 and 65535")
		case c.RecvBuffer < minBuffer || c.RecvBuffer > maxBuffer, c.SendBuffer < minBuffer || c.SendBuffer > maxBuffer:
			return errors.New("recv_buffer and send_buffer must be between 4 KiB and 1 GiB")
		case c.Congestion != "cubic" && c.Congestion != "reno":
			return errors.New("congestion must be cubic or reno")
		}
		s.croll = c
		return nil
	case "":
		return errors.New("type is required: gvisor or croll")
	}
	return fmt.Errorf("unknown type %q: gvisor or croll", s.Stack.Type)
}

func (t *inbound) Start(ctx context.Context, h crossloom.Handler) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		return net.ErrClosed
	}
	if t.eng != nil {
		return errors.New("tun: already started")
	}
	var dev device
	var name string
	var err error
	if t.s.FD != nil {
		dev, err = openFD(*t.s.FD)
	} else {
		dev, name, err = create(t.s.Name, t.s.MTU)
	}
	if err != nil {
		return fmt.Errorf("tun: %w", err)
	}
	cleanup := func() error { return nil }
	if t.s.System != nil {
		if cleanup, err = configure(name, t.s.MTU, t.s.System); err != nil {
			dev.Close()
			return fmt.Errorf("tun: %w", err)
		}
	}
	eng, err := start(ctx, dev, h, t.s)
	if err != nil {
		dev.Close()
		return errors.Join(fmt.Errorf("tun: %w", err), cleanup())
	}
	t.eng, t.cleanup = eng, cleanup
	return nil
}

func (t *inbound) Close() error {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.closed = true
	if t.eng == nil {
		return nil
	}
	err := errors.Join(t.cleanup(), t.eng.close())
	t.eng = nil
	return err
}

// one ip packet per call, no framing
type device interface {
	ReadPacket(buf []byte) (int, error)
	WritePacket(pkt []byte) error
	Close() error
}

// a device that leaves tcp segmentation and checksums to the system: a packet
// read from it may hold many segments and has an unfinished checksum, and
// WriteOffload writes one like that
type offloader interface {
	WriteOffload(parts [][]byte, o offload) error
}

// how the system finishes a written tcp packet
type offload struct {
	headers    uint16 // length of the ip and tcp headers
	csumStart  uint16 // where the checksummed part starts
	csumOffset uint16 // where in that part the checksum is stored
	mss        uint16 // payload of one segment; 0 when the packet is one
	ipv6       bool
}

func durationOf(d crossloom.Duration) time.Duration { return time.Duration(d) }
