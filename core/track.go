package core

import (
	"cmp"
	"context"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/crossloom/crossloom/pkg/crossloom"
)

// a tcp connection or a udp flow
type Connection struct {
	ID        uint64            `json:"id,omitzero"`
	Inbound   string            `json:"inbound"`
	Network   crossloom.Network `json:"network"`
	Source    string            `json:"source,omitempty"`
	Dest      crossloom.Addr    `json:"dest,omitzero"`
	User      string            `json:"user,omitempty"`
	Outbounds []string          `json:"outbounds"`
	Opened    time.Time         `json:"opened,omitzero"`
	Up        uint64            `json:"up"`
	Down      uint64            `json:"down"`
	Dropped   uint64            `json:"dropped,omitempty"`
}

// rejected connections were never opened: no id, no opened time
type Event struct {
	Type       string     `json:"type"`
	Time       time.Time  `json:"time"`
	Connection Connection `json:"connection"`
	Error      string     `json:"error,omitempty"`
}

// payload bytes; up is inbound to outbound
type Totals struct {
	Up   uint64 `json:"up"`
	Down uint64 `json:"down"`
}

// since start, open connections included
type Stats struct {
	Connections int               `json:"connections"`
	Total       Totals            `json:"total"`
	Users       map[string]Totals `json:"users"`
	Inbounds    map[string]Totals `json:"inbounds"`
	Outbounds   map[string]Totals `json:"outbounds"`
}

// how far a subscriber may fall behind before it is dropped
const EventBuffer = 1024

type leg struct{ up, down atomic.Uint64 }

type conn struct {
	info    Connection // immutable after open, except Outbounds under mu
	cancel  context.CancelFunc
	dropped atomic.Uint64
	mu      sync.Mutex
	legs    map[string]*leg
}

type tracker struct {
	mu       sync.Mutex
	next     uint64
	conns    map[uint64]*conn
	closed   Stats
	watchers map[chan Event]struct{}
	active   sync.WaitGroup
	stopped  bool
}

func (t *tracker) init() {
	t.conns = map[uint64]*conn{}
	t.watchers = map[chan Event]struct{}{}
	t.closed = Stats{Users: map[string]Totals{}, Inbounds: map[string]Totals{}, Outbounds: map[string]Totals{}}
}

// refuses new connections, ends open ones and waits for them
func (t *tracker) stop() {
	t.mu.Lock()
	t.stopped = true
	for _, c := range t.conns {
		c.cancel()
	}
	t.mu.Unlock()
	t.active.Wait()
}

func describe(m *crossloom.Metadata) Connection {
	c := Connection{Inbound: m.Inbound, Network: m.Network, Dest: m.Dest, User: m.User, Outbounds: []string{}}
	if m.Source.IsValid() {
		c.Source = m.Source.String()
	}
	return c
}

// nil when the core is closing
func (t *tracker) open(ctx context.Context, m *crossloom.Metadata) (*conn, context.Context) {
	ctx, cancel := context.WithCancel(ctx)
	c := &conn{info: describe(m), cancel: cancel, legs: map[string]*leg{}}
	c.info.Opened = time.Now()
	t.mu.Lock()
	if t.stopped {
		t.mu.Unlock()
		cancel()
		return nil, nil
	}
	t.next++
	c.info.ID = t.next
	t.conns[c.info.ID] = c
	t.active.Add(1)
	t.emitLocked(Event{Type: "open", Time: c.info.Opened, Connection: c.snapshot()})
	t.mu.Unlock()
	return c, ctx
}

func (c *conn) leg(outbound string) *leg {
	c.mu.Lock()
	defer c.mu.Unlock()
	l := c.legs[outbound]
	if l == nil {
		l = &leg{}
		c.legs[outbound] = l
		c.info.Outbounds = append(c.info.Outbounds, outbound)
	}
	return l
}

func (c *conn) snapshot() Connection {
	c.mu.Lock()
	defer c.mu.Unlock()
	s := c.info
	s.Outbounds = slices.Clone(c.info.Outbounds)
	for _, l := range c.legs {
		s.Up += l.up.Load()
		s.Down += l.down.Load()
	}
	s.Dropped = c.dropped.Load()
	return s
}

func add(m map[string]Totals, key string, up, down uint64) {
	if key == "" {
		return
	}
	v := m[key]
	v.Up += up
	v.Down += down
	m[key] = v
}

func (t *tracker) finish(c *conn, err error) {
	c.cancel()
	final := c.snapshot()
	ev := Event{Type: "close", Time: time.Now(), Connection: final}
	if err != nil {
		ev.Error = err.Error()
	}
	t.mu.Lock()
	delete(t.conns, c.info.ID)
	s := &t.closed
	s.Total.Up += final.Up
	s.Total.Down += final.Down
	add(s.Users, final.User, final.Up, final.Down)
	add(s.Inbounds, final.Inbound, final.Up, final.Down)
	c.mu.Lock()
	for tag, l := range c.legs {
		add(s.Outbounds, tag, l.up.Load(), l.down.Load())
	}
	c.mu.Unlock()
	t.emitLocked(ev)
	t.mu.Unlock()
	t.active.Done()
}

func (t *tracker) reject(m *crossloom.Metadata, err error) {
	t.mu.Lock()
	t.emitLocked(Event{Type: "reject", Time: time.Now(), Connection: describe(m), Error: err.Error()})
	t.mu.Unlock()
}

func (t *tracker) emitLocked(ev Event) {
	for ch := range t.watchers {
		select {
		case ch <- ev:
		default:
			delete(t.watchers, ch)
			close(ch)
		}
	}
}

// the channel closes when stop is called or the subscriber falls more than
// EventBuffer events behind
func (t *tracker) Subscribe() (<-chan Event, func()) {
	ch := make(chan Event, EventBuffer)
	t.mu.Lock()
	t.watchers[ch] = struct{}{}
	t.mu.Unlock()
	return ch, sync.OnceFunc(func() {
		t.mu.Lock()
		defer t.mu.Unlock()
		if _, ok := t.watchers[ch]; ok {
			delete(t.watchers, ch)
			close(ch)
		}
	})
}

// empty fields match everything
type Filter struct {
	ID       uint64
	User     string
	Inbound  string
	Outbound string
}

func (f Filter) match(c Connection) bool {
	return (f.ID == 0 || c.ID == f.ID) &&
		(f.User == "" || c.User == f.User) &&
		(f.Inbound == "" || c.Inbound == f.Inbound) &&
		(f.Outbound == "" || slices.Contains(c.Outbounds, f.Outbound))
}

func (t *tracker) list() []*conn {
	t.mu.Lock()
	defer t.mu.Unlock()
	out := slices.Collect(maps.Values(t.conns))
	slices.SortFunc(out, func(a, b *conn) int { return cmp.Compare(a.info.ID, b.info.ID) })
	return out
}

// ordered by id
func (t *tracker) Connections(f Filter) []Connection {
	out := []Connection{}
	for _, c := range t.list() {
		if s := c.snapshot(); f.match(s) {
			out = append(out, s)
		}
	}
	return out
}

// returns how many it ended
func (t *tracker) CloseConnections(f Filter) int {
	n := 0
	for _, c := range t.list() {
		if f.match(c.snapshot()) {
			c.cancel()
			n++
		}
	}
	return n
}

func (t *tracker) Stats() Stats {
	t.mu.Lock()
	s := Stats{
		Total: t.closed.Total, Users: maps.Clone(t.closed.Users),
		Inbounds: maps.Clone(t.closed.Inbounds), Outbounds: maps.Clone(t.closed.Outbounds),
	}
	live := slices.Collect(maps.Values(t.conns))
	t.mu.Unlock()
	s.Connections = len(live)
	for _, c := range live {
		v := c.snapshot()
		s.Total.Up += v.Up
		s.Total.Down += v.Down
		add(s.Users, v.User, v.Up, v.Down)
		add(s.Inbounds, v.Inbound, v.Up, v.Down)
		c.mu.Lock()
		for tag, l := range c.legs {
			add(s.Outbounds, tag, l.up.Load(), l.down.Load())
		}
		c.mu.Unlock()
	}
	return s
}
