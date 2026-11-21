package tun

import (
	"errors"
	"strconv"
)

func checkSystem(y *systemSettings) error {
	if len(y.Routes) > 0 && (y.Table == 0 || y.Priority == 0) {
		return errors.New("routes need table and priority")
	}
	if (len(y.Exclude) > 0 || y.ExcludeMark != 0) && len(y.Routes) == 0 {
		return errors.New("exclude and exclude_mark need routes")
	}
	if y.Priority > 0 && y.Priority < 3 {
		return errors.New("priority must leave room for the exclude rules before it")
	}
	return nil
}

// configure brings the device up with its addresses and sends routes to
// it through a separate table. Excluded destinations and marked sockets
// keep the main table, by rules just before the table's rule:
//
//	priority-2: fwmark exclude_mark lookup main
//	priority-1: to exclude lookup main
//	priority:   lookup table
func configure(name string, mtu uint32, y *systemSettings) (func() error, error) {
	var undo steps
	fail := func(err error) (func() error, error) { return nil, errors.Join(err, undo.undo()) }
	if err := run("ip", "link", "set", "dev", name, "mtu", strconv.FormatUint(uint64(mtu), 10), "up"); err != nil {
		return fail(err)
	}
	for _, a := range y.Address {
		if err := run("ip", "addr", "add", a.String(), "dev", name); err != nil {
			return fail(err)
		}
		undo = append(undo, func() error { return run("ip", "addr", "del", a.String(), "dev", name) })
	}
	table := strconv.FormatUint(uint64(y.Table), 10)
	prio := func(d uint32) string { return strconv.FormatUint(uint64(y.Priority-d), 10) }
	families := map[bool]bool{}
	for _, r := range y.Routes {
		if err := run("ip", "route", "add", r.String(), "dev", name, "table", table); err != nil {
			return fail(err)
		}
		undo = append(undo, func() error { return run("ip", "route", "del", r.String(), "dev", name, "table", table) })
		families[r.Addr().Is4()] = true
	}
	for v4 := range families {
		f := family(v4)
		if err := ruleAdd(&undo, f, "pref", prio(0), "lookup", table); err != nil {
			return fail(err)
		}
		if y.ExcludeMark != 0 {
			if err := ruleAdd(&undo, f, "pref", prio(2), "fwmark", strconv.FormatUint(uint64(y.ExcludeMark), 10), "lookup", "main"); err != nil {
				return fail(err)
			}
		}
	}
	for _, x := range y.Exclude {
		if !families[x.Addr().Is4()] {
			continue // nothing of this family goes to the device
		}
		if err := ruleAdd(&undo, family(x.Addr().Is4()), "pref", prio(1), "to", x.String(), "lookup", "main"); err != nil {
			return fail(err)
		}
	}
	return undo.undo, nil
}

func ruleAdd(undo *steps, args ...string) error {
	add := append([]string{args[0], "rule", "add"}, args[1:]...)
	if err := run("ip", add...); err != nil {
		return err
	}
	del := append([]string{args[0], "rule", "del"}, args[1:]...)
	*undo = append(*undo, func() error { return run("ip", del...) })
	return nil
}
