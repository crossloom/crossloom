// Package core connects inbounds to outbounds through explicit routes and
// keeps track of the connections it carries. It has no policy of its own:
// everything it does is set through State or the methods below.
package core

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/crossloom/crossloom/pkg/crossloom"
)

var (
	// ErrNotFound means the named object does not exist.
	ErrNotFound = errors.New("not found")
	// ErrConflict means the change would leave the state inconsistent.
	ErrConflict = errors.New("conflict")
)

type outbound struct {
	Module
	inst crossloom.Outbound
}

type inbound struct {
	Module
	inst crossloom.Inbound
}

// snapshot is the read-only view used on the connection path.
type snapshot struct {
	keys      map[string]string // key -> user name
	users     map[string]string // user name -> key
	outbounds map[string]outbound
	rules     []rule
	routes    []Rule
}

type Core struct {
	ctx    context.Context
	cancel context.CancelFunc

	mu       sync.Mutex // serializes changes
	live     atomic.Pointer[snapshot]
	inbounds map[string]inbound

	tracker
}

func New() *Core {
	ctx, cancel := context.WithCancel(context.Background())
	c := &Core{ctx: ctx, cancel: cancel, inbounds: make(map[string]inbound)}
	c.live.Store(&snapshot{keys: map[string]string{}, users: map[string]string{}, outbounds: map[string]outbound{}})
	c.tracker.init()
	return c
}

func (s *snapshot) clone() *snapshot {
	return &snapshot{
		keys: maps.Clone(s.keys), users: maps.Clone(s.users), outbounds: maps.Clone(s.outbounds),
		rules: s.rules, routes: s.routes,
	}
}

// Apply loads a full state into an empty core. Users, outbounds and routes
// are set before any inbound starts. Duplicate names and tags are errors.
func (c *Core) Apply(s State) error {
	seen := map[string]bool{}
	for i, u := range s.Users {
		if seen["user "+u.Name] {
			return fmt.Errorf("users[%d]: duplicate name %q", i, u.Name)
		}
		seen["user "+u.Name] = true
		if err := c.PutUser(u); err != nil {
			return fmt.Errorf("users[%d]: %w", i, err)
		}
	}
	for i, m := range s.Outbounds {
		if seen["outbound "+m.Tag] {
			return fmt.Errorf("outbounds[%d]: duplicate tag %q", i, m.Tag)
		}
		seen["outbound "+m.Tag] = true
		if err := c.PutOutbound(m); err != nil {
			return fmt.Errorf("outbounds[%d] %q: %w", i, m.Tag, err)
		}
	}
	if err := c.PutRoutes(s.Routes); err != nil {
		return err
	}
	for i, m := range s.Inbounds {
		if seen["inbound "+m.Tag] {
			return fmt.Errorf("inbounds[%d]: duplicate tag %q", i, m.Tag)
		}
		seen["inbound "+m.Tag] = true
		if err := c.PutInbound(m); err != nil {
			return fmt.Errorf("inbounds[%d] %q: %w", i, m.Tag, err)
		}
	}
	return nil
}

// Snapshot returns the current state.
func (c *Core) Snapshot() State {
	c.mu.Lock()
	defer c.mu.Unlock()
	s := c.live.Load()
	return State{Users: c.usersLocked(s), Inbounds: c.inboundsLocked(), Outbounds: outboundsOf(s), Routes: slices.Clone(s.routes)}
}

// Close stops all inbounds, ends all connections and closes all outbounds.
func (c *Core) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	var err error
	for _, in := range c.inbounds {
		err = errors.Join(err, in.inst.Close())
	}
	c.inbounds = map[string]inbound{}
	c.cancel()
	c.tracker.stop()
	for _, out := range c.live.Load().outbounds {
		err = errors.Join(err, out.inst.Close())
	}
	return err
}

func (c *Core) Users() []User {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.usersLocked(c.live.Load())
}

func (c *Core) usersLocked(s *snapshot) []User {
	out := make([]User, 0, len(s.users))
	for _, name := range slices.Sorted(maps.Keys(s.users)) {
		out = append(out, User{Name: name, Key: s.users[name]})
	}
	return out
}

// PutUser creates or replaces a user. Existing connections are not touched.
func (c *Core) PutUser(u User) error {
	if u.Name == "" {
		return errors.New("user name is required")
	}
	if len(u.Key) == 0 || len(u.Key) > 255 {
		return errors.New("user key must be 1 to 255 bytes")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	s := c.live.Load()
	if owner, ok := s.keys[u.Key]; ok && owner != u.Name {
		return fmt.Errorf("%w: key belongs to user %q", ErrConflict, owner)
	}
	n := s.clone()
	if old, ok := n.users[u.Name]; ok {
		delete(n.keys, old)
	}
	n.users[u.Name], n.keys[u.Key] = u.Key, u.Name
	c.live.Store(n)
	return nil
}

// DeleteUser removes a user. Existing connections are not touched.
func (c *Core) DeleteUser(name string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	s := c.live.Load()
	key, ok := s.users[name]
	if !ok {
		return fmt.Errorf("user %q: %w", name, ErrNotFound)
	}
	n := s.clone()
	delete(n.users, name)
	delete(n.keys, key)
	c.live.Store(n)
	return nil
}

func outboundsOf(s *snapshot) []Module {
	out := make([]Module, 0, len(s.outbounds))
	for _, tag := range slices.Sorted(maps.Keys(s.outbounds)) {
		out = append(out, s.outbounds[tag].Module)
	}
	return out
}

func (c *Core) Outbounds() []Module {
	c.mu.Lock()
	defer c.mu.Unlock()
	return outboundsOf(c.live.Load())
}

// PutOutbound creates or replaces an outbound. A replaced outbound is
// closed; connections it already opened continue.
func (c *Core) PutOutbound(m Module) error {
	if m.Tag == "" {
		return errors.New("outbound tag is required")
	}
	inst, err := crossloom.NewOutbound(m.spec())
	if err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	n := c.live.Load().clone()
	old, replaced := n.outbounds[m.Tag]
	n.outbounds[m.Tag] = outbound{m, inst}
	c.live.Store(n)
	if replaced {
		return old.inst.Close()
	}
	return nil
}

// DeleteOutbound removes and closes an outbound that no route uses.
func (c *Core) DeleteOutbound(tag string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	s := c.live.Load()
	old, ok := s.outbounds[tag]
	if !ok {
		return fmt.Errorf("outbound %q: %w", tag, ErrNotFound)
	}
	for i, r := range s.routes {
		if r.Outbound == tag {
			return fmt.Errorf("%w: routes[%d] uses outbound %q", ErrConflict, i, tag)
		}
	}
	n := s.clone()
	delete(n.outbounds, tag)
	c.live.Store(n)
	return old.inst.Close()
}

func (c *Core) Routes() []Rule {
	return slices.Clone(c.live.Load().routes)
}

// PutRoutes replaces the route list. Every route must name an existing
// outbound. New routes apply to new connections and to later UDP packets
// of existing associations.
func (c *Core) PutRoutes(routes []Rule) error {
	rules, err := compileRules(routes)
	if err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	n := c.live.Load().clone()
	for i, r := range rules {
		if _, ok := n.outbounds[r.outbound]; !ok {
			return fmt.Errorf("%w: routes[%d]: no outbound %q", ErrConflict, i, r.outbound)
		}
	}
	n.rules, n.routes = rules, slices.Clone(routes)
	if n.routes == nil {
		n.routes = []Rule{}
	}
	c.live.Store(n)
	return nil
}

func (c *Core) Inbounds() []Module {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.inboundsLocked()
}

func (c *Core) inboundsLocked() []Module {
	out := make([]Module, 0, len(c.inbounds))
	for _, tag := range slices.Sorted(maps.Keys(c.inbounds)) {
		out = append(out, c.inbounds[tag].Module)
	}
	return out
}

// PutInbound creates or replaces an inbound. A replaced inbound is closed
// before the new one starts, so both may use the same address; if the new
// one fails to start, the tag is left without an inbound.
func (c *Core) PutInbound(m Module) error {
	if m.Tag == "" {
		return errors.New("inbound tag is required")
	}
	inst, err := crossloom.NewInbound(m.spec())
	if err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if old, ok := c.inbounds[m.Tag]; ok {
		delete(c.inbounds, m.Tag)
		if err := old.inst.Close(); err != nil {
			_ = inst.Close()
			return fmt.Errorf("close previous inbound: %w", err)
		}
	}
	if err := inst.Start(c.ctx, handler{c, m.Tag}); err != nil {
		_ = inst.Close()
		return err
	}
	c.inbounds[m.Tag] = inbound{m, inst}
	return nil
}

// DeleteInbound stops an inbound.
func (c *Core) DeleteInbound(tag string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	old, ok := c.inbounds[tag]
	if !ok {
		return fmt.Errorf("inbound %q: %w", tag, ErrNotFound)
	}
	delete(c.inbounds, tag)
	return old.inst.Close()
}
