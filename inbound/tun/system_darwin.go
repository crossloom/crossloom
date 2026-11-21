package tun

import (
	"errors"
	"net/netip"
	"strconv"
	"strings"
)

func checkSystem(y *systemSettings) error {
	if y.Table != 0 || y.Priority != 0 || y.ExcludeMark != 0 {
		return errors.New("table, priority and exclude_mark are Linux only")
	}
	return nil
}

// configure brings the device up with its addresses and adds routes to
// it. Excluded destinations get a route through whatever they used before.
// A route must not equal an existing one: use 0.0.0.0/1 and 128.0.0.0/1
// rather than 0.0.0.0/0.
func configure(name string, mtu uint32, y *systemSettings) (func() error, error) {
	var undo steps
	fail := func(err error) (func() error, error) { return nil, errors.Join(err, undo.undo()) }
	if err := run("ifconfig", name, "mtu", strconv.FormatUint(uint64(mtu), 10), "up"); err != nil {
		return fail(err)
	}
	for _, a := range y.Address {
		var err error
		if a.Addr().Is4() {
			err = run("ifconfig", name, "inet", a.String(), a.Addr().String(), "alias")
		} else {
			err = run("ifconfig", name, "inet6", a.Addr().String(), "prefixlen", strconv.Itoa(a.Bits()), "alias")
		}
		if err != nil {
			return fail(err)
		}
	}
	// Look up current routes for exclusions before adding ours.
	for _, x := range y.Exclude {
		via, err := currentRoute(x.Addr())
		if err != nil {
			return fail(err)
		}
		args := append(routeArgs(x), via...)
		if err := run("route", append([]string{"-n", "add"}, args...)...); err != nil {
			return fail(err)
		}
		undo = append(undo, func() error { return run("route", append([]string{"-n", "delete"}, routeArgs(x)...)...) })
	}
	for _, r := range y.Routes {
		args := append(routeArgs(r), "-interface", name)
		if err := run("route", append([]string{"-n", "add"}, args...)...); err != nil {
			return fail(err)
		}
		undo = append(undo, func() error { return run("route", append([]string{"-n", "delete"}, routeArgs(r)...)...) })
	}
	return undo.undo, nil
}

func routeArgs(p netip.Prefix) []string {
	if p.Addr().Is4() {
		return []string{"-net", p.String()}
	}
	return []string{"-inet6", "-net", p.String()}
}

// currentRoute returns the gateway or interface arguments of the route
// the system uses for a.
func currentRoute(a netip.Addr) ([]string, error) {
	args := []string{"-n", "get"}
	if a.Is6() {
		args = append(args, "-inet6")
	}
	out, err := output("route", append(args, a.String())...)
	if err != nil {
		return nil, err
	}
	var gateway, iface string
	for line := range strings.SplitSeq(out, "\n") {
		k, v, ok := strings.Cut(strings.TrimSpace(line), ":")
		if !ok {
			continue
		}
		switch strings.TrimSpace(k) {
		case "gateway":
			gateway = strings.TrimSpace(v)
		case "interface":
			iface = strings.TrimSpace(v)
		}
	}
	switch {
	case gateway != "":
		return []string{gateway}, nil
	case iface != "":
		return []string{"-interface", iface}, nil
	}
	return nil, errors.New("no route to " + a.String())
}
