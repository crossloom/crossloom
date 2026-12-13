// Package tun is an inbound that terminates IP packets from a TUN device
// in a userspace TCP/IP stack (gVisor netstack).
//
// Optional parts, each enabled by its own settings: fake_ip answers DNS
// queries with addresses from a private pool and maps them back to
// domains; sniff reads the domain from TLS ClientHello or the HTTP Host
// header; system assigns addresses and installs routes.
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
	// Name of a device to create or attach to.
	Name string `json:"name"`
	// FD of an already opened device, for example from Android
	// VpnService or a parent process.
	FD *int `json:"fd"`
	// MTU of the device.
	MTU uint32 `json:"mtu"`
	// UDPTimeout closes a UDP flow after this long without packets from
	// the device. 0 keeps flows open until the inbound is closed.
	UDPTimeout *crossloom.Duration `json:"udp_timeout"`

	FakeIP *fakeIPSettings `json:"fake_ip"`
	Sniff  *sniffSettings  `json:"sniff"`
	System *systemSettings `json:"system"`
}

type fakeIPSettings struct {
	// DNS is the address inside the tunnel that answers queries. Point
	// the system resolver at it.
	DNS netip.AddrPort `json:"dns"`
	// IPv4 and IPv6 are the pools; at least one is required. A domain
	// gets the same offset in both.
	IPv4 netip.Prefix `json:"ipv4"`
	IPv6 netip.Prefix `json:"ipv6"`
	// TTL is the time to live in answers.
	TTL crossloom.Duration `json:"ttl"`
	// Upstream receives queries other than A and AAAA, sent through the
	// core like any UDP packet. Without it they are answered NOTIMP.
	Upstream crossloom.Addr `json:"upstream"`
}

type sniffSettings struct {
	// Timeout bounds the wait for the client's first bytes. Protocols
	// where the server speaks first wait this long.
	Timeout crossloom.Duration `json:"timeout"`
}

type systemSettings struct {
	// Address is assigned to the device.
	Address []netip.Prefix `json:"address"`
	// Routes are sent into the device.
	Routes []netip.Prefix `json:"routes"`
	// Exclude keeps these destinations on the routes they had before,
	// typically the server's address.
	Exclude []netip.Prefix `json:"exclude"`
	// Linux: Routes go into Table, looked up by a rule at Priority;
	// Exclude rules sit just before it. ExcludeMark sends sockets with
	// this mark (see the direct outbound) past the device too.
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

// New validates settings. The device is opened by Start.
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

// device carries one IP packet per call, without any framing.
type device interface {
	ReadPacket(buf []byte) (int, error)
	WritePacket(pkt []byte) error
	Close() error
}

// offloader is a device that leaves TCP segmentation and checksums to
// the system. A packet read from it may hold many segments and carries
// an unfinished checksum; WriteOffload writes such a packet.
type offloader interface {
	WriteOffload(parts [][]byte, o offload) error
}

// offload tells the system how to finish a written TCP packet.
type offload struct {
	headers    uint16 // length of the IP and TCP headers
	csumStart  uint16 // where the checksummed part starts
	csumOffset uint16 // where in that part the checksum is stored
	mss        uint16 // payload of one segment; 0 when the packet is one
	ipv6       bool
}

func durationOf(d crossloom.Duration) time.Duration { return time.Duration(d) }
