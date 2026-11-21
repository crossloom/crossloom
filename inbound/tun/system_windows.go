package tun

import (
	"errors"
	"net"
	"net/netip"
	"strconv"
	"unsafe"

	"golang.org/x/sys/windows"
)

func checkSystem(y *systemSettings) error {
	if y.Table != 0 || y.Priority != 0 || y.ExcludeMark != 0 {
		return errors.New("table, priority and exclude_mark are Linux only")
	}
	return nil
}

// configure assigns addresses and adds routes to the adapter. Excluded
// destinations get a route through whatever they used before.
func configure(name string, mtu uint32, y *systemSettings) (func() error, error) {
	var undo steps
	fail := func(err error) (func() error, error) { return nil, errors.Join(err, undo.undo()) }
	iface, err := net.InterfaceByName(name)
	if err != nil {
		return fail(err)
	}
	idx := strconv.Itoa(iface.Index)
	for _, v := range []string{"ipv4", "ipv6"} {
		if err := run("netsh", "interface", v, "set", "subinterface", idx, "mtu="+strconv.FormatUint(uint64(mtu), 10), "store=active"); err != nil {
			return fail(err)
		}
	}
	for _, a := range y.Address {
		if err := run("netsh", "interface", ipv(a.Addr()), "add", "address", idx, a.String(), "store=active"); err != nil {
			return fail(err)
		}
	}
	for _, x := range y.Exclude {
		ifIndex, gw, err := currentRoute(x.Addr(), uint32(iface.Index))
		if err != nil {
			return fail(err)
		}
		args := []string{"interface", ipv(x.Addr()), "add", "route", x.String(), strconv.Itoa(int(ifIndex)), "store=active"}
		if gw.IsValid() && !gw.IsUnspecified() {
			args = append(args, "nexthop="+gw.String())
		}
		if err := run("netsh", args...); err != nil {
			return fail(err)
		}
		undo = append(undo, func() error {
			return run("netsh", "interface", ipv(x.Addr()), "delete", "route", x.String(), strconv.Itoa(int(ifIndex)))
		})
	}
	for _, r := range y.Routes {
		if err := run("netsh", "interface", ipv(r.Addr()), "add", "route", r.String(), idx, "metric=0", "store=active"); err != nil {
			return fail(err)
		}
		undo = append(undo, func() error {
			return run("netsh", "interface", ipv(r.Addr()), "delete", "route", r.String(), idx)
		})
	}
	return undo.undo, nil
}

func ipv(a netip.Addr) string {
	if a.Is4() {
		return "ipv4"
	}
	return "ipv6"
}

// currentRoute finds the route the system uses for a, ignoring the
// adapter being configured: the longest matching prefix, then the lowest
// metric.
func currentRoute(a netip.Addr, skip uint32) (uint32, netip.Addr, error) {
	fam := uint16(windows.AF_INET)
	if a.Is6() {
		fam = windows.AF_INET6
	}
	var table *windows.MibIpForwardTable2
	if err := windows.GetIpForwardTable2(fam, &table); err != nil {
		return 0, netip.Addr{}, err
	}
	defer windows.FreeMibTable(unsafe.Pointer(table))
	var best *windows.MibIpForwardRow2
	for i, row := range table.Rows() {
		if row.InterfaceIndex == skip {
			continue
		}
		p, ok := prefixOf(&row.DestinationPrefix)
		if !ok || !p.Contains(a) {
			continue
		}
		if best == nil || row.DestinationPrefix.PrefixLength > best.DestinationPrefix.PrefixLength ||
			row.DestinationPrefix.PrefixLength == best.DestinationPrefix.PrefixLength && row.Metric < best.Metric {
			best = &table.Rows()[i]
		}
	}
	if best == nil {
		return 0, netip.Addr{}, errors.New("no route to " + a.String())
	}
	return best.InterfaceIndex, addrOf(&best.NextHop), nil
}

func addrOf(s *windows.RawSockaddrInet) netip.Addr {
	switch s.Family {
	case windows.AF_INET:
		v := (*windows.RawSockaddrInet4)(unsafe.Pointer(s))
		return netip.AddrFrom4(v.Addr)
	case windows.AF_INET6:
		v := (*windows.RawSockaddrInet6)(unsafe.Pointer(s))
		return netip.AddrFrom16(v.Addr)
	}
	return netip.Addr{}
}

func prefixOf(p *windows.IpAddressPrefix) (netip.Prefix, bool) {
	a := addrOf(&p.Prefix)
	if !a.IsValid() {
		return netip.Prefix{}, false
	}
	pre, err := a.Prefix(int(p.PrefixLength))
	return pre, err == nil
}
