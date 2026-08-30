package core

import (
	"errors"
	"fmt"
	"net/netip"
	"slices"
	"strconv"
	"strings"

	"github.com/crossloom/crossloom/pkg/crossloom"
)

type portRange struct{ first, last uint16 }

type rule struct {
	inbound, user, domain, suffix []string
	network                       crossloom.Network
	cidr                          []netip.Prefix
	port                          []portRange
	outbound                      string
}

func compileRules(in []Rule) ([]rule, error) {
	out := make([]rule, len(in))
	for i, r := range in {
		c := &out[i]
		fail := func(format string, args ...any) error {
			return fmt.Errorf("routes[%d]: %s", i, fmt.Sprintf(format, args...))
		}
		if r.Outbound == "" {
			return nil, fail("outbound is required")
		}
		c.outbound = r.Outbound
		c.inbound, c.user = slices.Clone(r.Inbound), slices.Clone(r.User)
		switch r.Network {
		case "":
		case "tcp":
			c.network = crossloom.TCP
		case "udp":
			c.network = crossloom.UDP
		default:
			return nil, fail("network must be tcp or udp")
		}
		for _, d := range r.Domain {
			if d = normalizeDomain(d); d == "" {
				return nil, fail("empty domain")
			}
			c.domain = append(c.domain, d)
		}
		for _, d := range r.DomainSuffix {
			if d = normalizeDomain(d); d == "" {
				return nil, fail("empty domain_suffix")
			}
			c.suffix = append(c.suffix, d)
		}
		for _, s := range r.CIDR {
			p, err := netip.ParsePrefix(s)
			if err != nil {
				return nil, fail("%v", err)
			}
			c.cidr = append(c.cidr, p.Masked())
		}
		for _, s := range r.Port {
			p, err := parsePortRange(s)
			if err != nil {
				return nil, fail("%v", err)
			}
			c.port = append(c.port, p)
		}
	}
	return out, nil
}

func parsePortRange(s string) (portRange, error) {
	first, last, ok := strings.Cut(s, "-")
	if !ok {
		last = first
	}
	a, err1 := strconv.ParseUint(first, 10, 16)
	b, err2 := strconv.ParseUint(last, 10, 16)
	if err1 != nil || err2 != nil || a == 0 || b < a {
		return portRange{}, errors.New("port must be N or N-M with 1 <= N <= M <= 65535, got " + strconv.Quote(s))
	}
	return portRange{uint16(a), uint16(b)}, nil
}

func normalizeDomain(d string) string {
	return strings.ToLower(strings.TrimSuffix(d, "."))
}

func (r *rule) match(m *crossloom.Metadata, domain string) bool {
	if len(r.inbound) != 0 && !slices.Contains(r.inbound, m.Inbound) {
		return false
	}
	if r.network != 0 && r.network != m.Network {
		return false
	}
	if len(r.user) != 0 && !slices.Contains(r.user, m.User) {
		return false
	}
	if len(r.port) != 0 && !slices.ContainsFunc(r.port, func(p portRange) bool {
		return m.Dest.Port >= p.first && m.Dest.Port <= p.last
	}) {
		return false
	}
	if len(r.domain) != 0 || len(r.suffix) != 0 {
		if domain == "" {
			return false
		}
		if !slices.Contains(r.domain, domain) && !slices.ContainsFunc(r.suffix, func(s string) bool {
			return domain == s || strings.HasSuffix(domain, "."+s)
		}) {
			return false
		}
	}
	if len(r.cidr) != 0 {
		ip := m.Dest.IP.Unmap()
		if !ip.IsValid() || !slices.ContainsFunc(r.cidr, func(p netip.Prefix) bool { return p.Contains(ip) }) {
			return false
		}
	}
	return true
}

func route(rules []rule, m *crossloom.Metadata) (string, bool) {
	domain := normalizeDomain(m.Dest.Domain)
	for i := range rules {
		if rules[i].match(m, domain) {
			return rules[i].outbound, true
		}
	}
	return "", false
}
