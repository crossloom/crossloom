package protect

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode"
)

var ErrDNSUnreachable = errors.New("no configured dns server could be reached")

// resolves a host name to its addresses. *net.Resolver satisfies it, and so
// does *Resolver
type Lookup interface {
	LookupIP(ctx context.Context, network, host string) ([]net.IP, error)
}

// implemented by lookups that can answer both address families in one call
type FamilyLookup interface {
	LookupFamilies(ctx context.Context, host string) (v6, v4 []net.IP, err error)
}

// holds any answer a resolver sends over UDP
const exchangeBufferSize = 4096

const (
	defaultDNSPort    = "53"
	defaultDNSTimeout = 3 * time.Second
	// bounds the whole attempt on the configured servers before the host's
	// resolver is asked
	configuredLookupBudget = 4 * time.Second
	// bounds how long one query waits for one server
	dnsQueryTimeout = 1500 * time.Millisecond
	// bounds the host's own resolver
	systemLookupBudget = 5 * time.Second
	// how many queries in a row go unanswered, with no answer in between,
	// before the configured servers count as dark
	ringDarkAfter = 3
)

// how long dark servers are left alone before a lookup asks them again
const ringDarkWindow = 30 * time.Second

// the public operators the ring knows: each IPv4 anycast with its IPv6 twin
const (
	cloudflareV4Addr = "1.1.1.1"
	cloudflareV6Addr = "2606:4700:4700::1111"
	googleV4Addr     = "8.8.8.8"
	googleV6Addr     = "2001:4860:4860::8888"
	quad9V4Addr      = "9.9.9.9"
	quad9V6Addr      = "2620:fe::fe"
)

// maps a public IPv4 resolver to the same operator's IPv6 address
var dnsIPv6Peer = map[string]string{
	cloudflareV4Addr:  cloudflareV6Addr,
	"1.0.0.1":         "2606:4700:4700::1001",
	googleV4Addr:      googleV6Addr,
	"8.8.4.4":         "2001:4860:4860::8844",
	quad9V4Addr:       quad9V6Addr,
	"149.112.112.112": "2620:fe::9",
}

// the fallback order when the configured resolver is one of the public
// operators above and stays silent
var publicOperators = [][2]string{
	{cloudflareV4Addr, cloudflareV6Addr},
	{googleV4Addr, googleV6Addr},
	{quad9V4Addr, quad9V6Addr},
}

// asks the configured DNS servers over protected sockets, in order, and the
// host's own resolver when they answer nothing
type Resolver struct {
	mu   sync.RWMutex
	ring *serverRing
	// the host's resolver, asked when the ring answers nothing. nil disables
	// the fallback; tests point it at a fake server
	system  *net.Resolver
	nowFunc func() time.Time
}

// returns a resolver over servers, a list in the form SplitDNSServers accepts
func NewResolver(servers string) *Resolver {
	r := &Resolver{system: net.DefaultResolver, nowFunc: time.Now}
	r.SetServers(servers)
	return r
}

func (r *Resolver) SetServers(servers string) {
	// the ring reads the clock through the Resolver so a test can hold it still
	ring := newServerRing(SplitDNSServers(servers), func() time.Time { return r.nowFunc() })
	r.mu.Lock()
	r.ring = ring
	r.mu.Unlock()
}

// returns the expanded server list in the order it is asked
func (r *Resolver) Servers() []string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.ring == nil {
		return nil
	}
	return append([]string(nil), r.ring.servers...)
}

func (r *Resolver) HasServers() bool {
	ring, _ := r.current()
	return ring != nil
}

// sends query to the ring's preferred server over a protected UDP socket and
// returns the response as the server sent it
func (r *Resolver) Exchange(ctx context.Context, query []byte) ([]byte, error) {
	ring, _ := r.current()
	if ring == nil {
		return nil, ErrDNSUnreachable
	}
	conn, err := ring.dial(ctx, "udp", "")
	if err != nil {
		return nil, err
	}
	defer func() { _ = conn.Close() }()
	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stop()
	if _, writeErr := conn.Write(query); writeErr != nil {
		return nil, fmt.Errorf("send query: %w", writeErr)
	}
	buf := make([]byte, exchangeBufferSize)
	// the wrapped conn bounds the read by dnsQueryTimeout and reports the
	// silence to the ring
	n, err := conn.Read(buf)
	if err != nil {
		return nil, fmt.Errorf("read answer: %w", err)
	}
	return buf[:n], nil
}

func (r *Resolver) current() (*serverRing, *net.Resolver) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.ring, r.system
}

func (r *Resolver) LookupIP(ctx context.Context, network, host string) ([]net.IP, error) {
	v6, v4, err := r.LookupFamilies(ctx, host)
	if err != nil {
		return nil, err
	}
	switch network {
	case "ip4":
		return v4, nil
	case "ip6":
		return v6, nil
	default:
		return append(v6, v4...), nil
	}
}

// resolves both address families and returns the IPv6 addresses, the IPv4
// addresses
func (r *Resolver) LookupFamilies(ctx context.Context, host string) ([]net.IP, []net.IP, error) {
	if v6, v4, ok := literalFamilies(host); ok {
		return v6, v4, nil
	}
	ring, system := r.current()
	if ring == nil {
		return r.lookupHostOnly(ctx, system, host)
	}
	configured := ring.resolver()
	dark := system != nil && ring.dark(r.nowFunc())

	var configuredErr, systemErr error
	if !dark {
		v6, v4, err := lookupBounded(ctx, configured, host, configuredLookupBudget)
		if len(v6) > 0 || len(v4) > 0 {
			return v6, v4, nil
		}
		if system == nil {
			return nil, nil, &lookupError{host: host, configured: err}
		}
		configuredErr = err
	}
	v6, v4, err := lookupBounded(ctx, system, host, systemLookupBudget)
	if len(v6) > 0 || len(v4) > 0 {
		return v6, v4, nil
	}
	systemErr = err
	if dark {
		// the host's resolver had nothing either, so the configured servers get
		// their turn after all, on the usual budget
		v6, v4, err = lookupBounded(ctx, configured, host, configuredLookupBudget)
		if len(v6) > 0 || len(v4) > 0 {
			return v6, v4, nil
		}
		configuredErr = err
	}
	return nil, nil, &lookupError{host: host, configured: configuredErr, system: systemErr}
}

func (r *Resolver) lookupHostOnly(ctx context.Context, system *net.Resolver, host string) ([]net.IP, []net.IP, error) {
	if system == nil {
		return nil, nil, &lookupError{host: host, configured: ErrDNSUnreachable}
	}
	v6, v4, err := lookupBounded(ctx, system, host, systemLookupBudget)
	if len(v6) > 0 || len(v4) > 0 {
		return v6, v4, nil
	}
	return nil, nil, &lookupError{host: host, system: err}
}

// answers an IP literal (zone allowed) without a lookup
func literalFamilies(host string) ([]net.IP, []net.IP, bool) {
	if i := strings.IndexByte(host, '%'); i >= 0 {
		host = host[:i]
	}
	ip := net.ParseIP(host)
	if ip == nil {
		return nil, nil, false
	}
	if ip.To4() != nil {
		return nil, []net.IP{ip}, true
	}
	return []net.IP{ip}, nil, true
}

func newServerRing(servers []string, now func() time.Time) *serverRing {
	list := expandDNSServers(servers)
	if len(list) == 0 {
		return nil
	}
	if now == nil {
		now = time.Now
	}
	return &serverRing{servers: list, now: now}
}

// splits a list a platform hands over as one string
func SplitDNSServers(list string) []string {
	return strings.FieldsFunc(list, func(r rune) bool {
		return r == ',' || r == ';' || unicode.IsSpace(r)
	})
}

// the configured servers in preference order, with a cursor that moves past a
// server only once it has stayed silent on a query
type serverRing struct {
	servers   []string
	now       func() time.Time
	preferred atomic.Int32
	// counts the queries that went unanswered since the last answer
	silences atomic.Int32
	darkAt   atomic.Int64
}

func (r *serverRing) resolver() *net.Resolver {
	return &net.Resolver{
		PreferGo: true,
		Dial:     r.dial,
	}
}

// reports whether the servers went unanswered recently enough for that to still
// be the expectation
func (r *serverRing) dark(now time.Time) bool {
	at := r.darkAt.Load()
	if at == 0 {
		return false
	}
	if now.Sub(time.Unix(0, at)) <= ringDarkWindow {
		return true
	}
	// time to ask again
	r.darkAt.Store(0)
	r.silences.Store(0)
	return false
}

func (r *serverRing) noteAnswer() {
	r.silences.Store(0)
	r.darkAt.Store(0)
}

func (r *serverRing) noteSilence(idx int) {
	r.demote(idx)
	if r.silences.Add(1) >= ringDarkAfter {
		r.darkAt.CompareAndSwap(0, r.now().UnixNano())
	}
}

// opens a query socket to the preferred server, or the next one that can be
// reached
func (r *serverRing) dial(ctx context.Context, network, _ string) (net.Conn, error) {
	dialer := net.Dialer{Timeout: defaultDNSTimeout, Control: controlFunc}
	count := len(r.servers)
	start := int(r.preferred.Load()) % count
	var firstErr error
	for i := range count {
		idx := (start + i) % count
		conn, err := dialer.DialContext(ctx, network, r.servers[idx])
		if err == nil {
			return wrapQuery(conn, r, idx), nil
		}
		if firstErr == nil {
			firstErr = err
		}
		if ctx.Err() != nil {
			break
		}
	}
	if firstErr == nil {
		return nil, ErrDNSUnreachable
	}
	return nil, fmt.Errorf("%w: %w", ErrDNSUnreachable, firstErr)
}

// moves the cursor past a server that stayed silent - once
func (r *serverRing) demote(idx int) {
	r.preferred.CompareAndSwap(int32(idx), int32((idx+1)%len(r.servers)))
}

// gives the server a bounded time to answer each read, and tells the ring when
// it did not
type queryConn struct {
	net.Conn
	ring *serverRing
	idx  int
}

func (c *queryConn) Read(p []byte) (int, error) {
	_ = c.SetReadDeadline(time.Now().Add(dnsQueryTimeout))
	n, err := c.Conn.Read(p)
	c.note(n, err)
	return n, err
}

// tells the ring how the read went: an answer, or the silence that moves the
// cursor on and, repeated, turns the ring dark
func (c *queryConn) note(n int, err error) {
	if err == nil && n > 0 {
		c.ring.noteAnswer()
		return
	}
	var netErr net.Error
	if (errors.As(err, &netErr) && netErr.Timeout()) || errors.Is(err, net.ErrClosed) {
		c.ring.noteSilence(c.idx)
	}
}

type packetQueryConn struct {
	*queryConn
	packet net.PacketConn
}

func (c *packetQueryConn) ReadFrom(p []byte) (int, net.Addr, error) {
	_ = c.packet.SetReadDeadline(time.Now().Add(dnsQueryTimeout))
	n, addr, err := c.packet.ReadFrom(p)
	c.note(n, err)
	return n, addr, err
}

func (c *packetQueryConn) WriteTo(p []byte, addr net.Addr) (int, error) {
	return c.packet.WriteTo(p, addr)
}

func wrapQuery(conn net.Conn, ring *serverRing, idx int) net.Conn {
	q := &queryConn{Conn: conn, ring: ring, idx: idx}
	if packet, ok := conn.(net.PacketConn); ok {
		return &packetQueryConn{queryConn: q, packet: packet}
	}
	return q
}

// normalizes each server and appends the IPv6 address of every known IPv4
// public resolver, dropping duplicates and keeping the given order
func expandDNSServers(servers []string) []string {
	out := make([]string, 0, len(servers)*2)
	seen := make(map[string]struct{}, len(servers)*2)
	add := func(addr string) {
		if _, dup := seen[addr]; dup {
			return
		}
		seen[addr] = struct{}{}
		out = append(out, addr)
	}
	publicPort := ""
	for _, entry := range servers {
		for _, server := range SplitDNSServers(entry) {
			for _, addr := range withIPv6Peer(server) {
				add(addr)
			}
			if host, port, err := net.SplitHostPort(normalizeDNSServer(server)); err == nil {
				if _, public := dnsIPv6Peer[host]; public && publicPort == "" {
					publicPort = port
				}
			}
		}
	}
	// the other operators, in their fixed order, behind whatever was configured
	// - and only when what was configured is one of them
	if publicPort != "" {
		for _, operator := range publicOperators {
			add(net.JoinHostPort(operator[0], publicPort))
			add(net.JoinHostPort(operator[1], publicPort))
		}
	}
	return out
}

func withIPv6Peer(server string) []string {
	addr := normalizeDNSServer(server)
	if addr == "" {
		return nil
	}
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return []string{addr}
	}
	peer, ok := dnsIPv6Peer[host]
	if !ok {
		return []string{addr}
	}
	return []string{addr, net.JoinHostPort(peer, port)}
}

func normalizeDNSServer(server string) string {
	trimmed := strings.TrimSpace(server)
	if trimmed == "" {
		return ""
	}
	if _, _, err := net.SplitHostPort(trimmed); err == nil {
		return trimmed
	}
	return net.JoinHostPort(strings.Trim(trimmed, "[]"), defaultDNSPort)
}

// what a lookup nobody answered says: which resolver was asked and what each
// one said
type lookupError struct {
	host       string
	configured error
	system     error
}

func (e *lookupError) Error() string {
	parts := make([]string, 0, 2)
	if e.configured != nil {
		parts = append(parts, "configured servers: "+e.configured.Error())
	}
	if e.system != nil {
		parts = append(parts, "host resolver: "+e.system.Error())
	}
	return "lookup " + e.host + ": " + strings.Join(parts, "; ")
}

func (e *lookupError) Unwrap() []error {
	errs := make([]error, 0, 2)
	if e.configured != nil {
		errs = append(errs, e.configured)
	}
	if e.system != nil {
		errs = append(errs, e.system)
	}
	return errs
}

// lookupBoth on a budget of its own within ctx
func lookupBounded(
	ctx context.Context, r *net.Resolver, host string, budget time.Duration,
) ([]net.IP, []net.IP, error) {
	bounded, cancel := context.WithTimeout(ctx, budget)
	defer cancel()
	return lookupBoth(bounded, r, host)
}

// resolves both address families through one resolver, concurrently
func lookupBoth(ctx context.Context, r *net.Resolver, host string) ([]net.IP, []net.IP, error) {
	type answer struct {
		ips []net.IP
		err error
	}
	ch6, ch4 := make(chan answer, 1), make(chan answer, 1)
	go func() {
		ips, lookupErr := lookupFamily(ctx, r, "ip6", host)
		ch6 <- answer{ips: ips, err: lookupErr}
	}()
	go func() {
		ips, lookupErr := lookupFamily(ctx, r, "ip4", host)
		ch4 <- answer{ips: ips, err: lookupErr}
	}()
	got6, got4 := <-ch6, <-ch4

	if len(got6.ips) == 0 && len(got4.ips) == 0 {
		return nil, nil, firstNonNil(got6.err, got4.err)
	}
	return got6.ips, got4.ips, nil
}

func lookupFamily(ctx context.Context, r *net.Resolver, network, host string) ([]net.IP, error) {
	ips, err := r.LookupIP(ctx, network, host)
	if err != nil {
		return nil, fmt.Errorf("lookup %s: %w", network, err)
	}
	return ips, nil
}

func firstNonNil(errs ...error) error {
	for _, err := range errs {
		if err != nil {
			return err
		}
	}
	return ErrNoAddresses
}
