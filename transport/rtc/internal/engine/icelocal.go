package engine

import (
	"errors"
	"fmt"
	"net"
	"net/netip"
	"slices"

	"github.com/crossloom/crossloom/transport/rtc/internal/protect"
)

// the refusals at start of a ice.local_ip ICE would gather nothing on
var (
	ErrICELocalIP = errors.New("ice.local_ip must be one IPv4 unicast address of a host interface: " +
		"not unspecified, loopback, multicast, broadcast or link-local")
	ErrICELocalIPNotLocal = errors.New("ice.local_ip is not an address of this host")
	ErrICELocalIPDown     = errors.New("ice.local_ip is on an interface that is down")
	ErrICELocalIPLoopback = errors.New("ice.local_ip is on a loopback interface, which ICE does not gather on")
	ErrICELocalIPHidden   = errors.New("ice.local_ip is on a tunnel interface the protected net hides from ICE")
)

// the session's part of every pion API a carrier builds
type PionSession struct {
	DTLSProfile DTLSProfile
	LocalIP     netip.Addr
	UDPPorts    PortRange
}

// returns the session's part of the pion settings
func (c Config) Pion() PionSession {
	return PionSession{DTLSProfile: c.DTLSProfile, LocalIP: c.ICELocalIP, UDPPorts: c.ICEUDPPorts}
}

// a carrier's own options with the session's fields filled in
func (p PionSession) Options(o PionSettingsOptions) PionSettingsOptions {
	o.DTLSProfile = p.DTLSProfile
	o.LocalIP = p.LocalIP
	o.UDPPorts = p.UDPPorts
	return o
}

func ParseICELocalIP(value string) (netip.Addr, error) {
	if value == "" {
		return netip.Addr{}, nil
	}
	parsed, err := netip.ParseAddr(value)
	addr := parsed.Unmap()
	if err != nil || !addr.Is4() || addr.IsUnspecified() || addr.IsLoopback() || addr.IsMulticast() ||
		addr == netip.AddrFrom4([4]byte{255, 255, 255, 255}) || addr.IsLinkLocalUnicast() {
		return netip.Addr{}, fmt.Errorf("%w: %q", ErrICELocalIP, value)
	}
	return addr, nil
}

// returns nil when addr is unset or ICE can gather on it
func CheckLocalIP(addr netip.Addr, protected bool) error {
	return checkLocalIP(addr, protected, hostInterfaces)
}

type localInterface struct {
	name  string
	flags net.Flags
	addrs []netip.Addr
}

func checkLocalIP(addr netip.Addr, protected bool, list func() ([]localInterface, error)) error {
	if !addr.IsValid() {
		return nil
	}
	ifcs, err := list()
	if err != nil {
		return fmt.Errorf("ice.local_ip: list the host's interfaces: %w", err)
	}
	refusal, where := ErrICELocalIPNotLocal, ""
	for _, ifc := range ifcs {
		if !slices.Contains(ifc.addrs, addr.Unmap()) {
			continue
		}
		why := gatherRefusal(ifc, protected)
		if why == nil {
			return nil
		}
		refusal, where = why, " on "+ifc.name
	}
	return fmt.Errorf("%w: %s%s", refusal, addr, where)
}

// why ICE would not gather on ifc, nil when it would
func gatherRefusal(ifc localInterface, protected bool) error {
	switch {
	case ifc.flags&net.FlagUp == 0:
		return ErrICELocalIPDown
	case ifc.flags&net.FlagLoopback != 0:
		return ErrICELocalIPLoopback
	case protected && protect.IsTunnelInterface(ifc.name):
		return ErrICELocalIPHidden
	default:
		return nil
	}
}

// lists the host's interfaces with their addresses, unmapped
func hostInterfaces() ([]localInterface, error) {
	ifcs, err := net.Interfaces()
	if err != nil {
		return nil, fmt.Errorf("interfaces: %w", err)
	}
	out := make([]localInterface, 0, len(ifcs))
	for _, ifc := range ifcs {
		addrs, err := ifc.Addrs()
		if err != nil {
			return nil, fmt.Errorf("addresses of %s: %w", ifc.Name, err)
		}
		li := localInterface{name: ifc.Name, flags: ifc.Flags}
		for _, a := range addrs {
			if n, ok := a.(*net.IPNet); ok {
				if ip, ok := netip.AddrFromSlice(n.IP); ok {
					li.addrs = append(li.addrs, ip.Unmap())
				}
			}
		}
		out = append(out, li)
	}
	return out, nil
}

func iceIPFilter(opts PionSettingsOptions) func(net.IP) bool {
	if !opts.IPv4Only && !opts.LocalIP.IsValid() {
		return nil
	}
	local := opts.LocalIP.Unmap()
	return func(ip net.IP) bool {
		if opts.IPv4Only && ip.To4() == nil {
			return false
		}
		if !local.IsValid() {
			return true
		}
		addr, ok := netip.AddrFromSlice(ip)
		return ok && addr.Unmap() == local
	}
}
