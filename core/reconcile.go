package core

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
)

// Reconcile changes the running state into s, touching only what differs:
// unchanged inbounds keep their sockets and unchanged outbounds keep their
// instances. s is checked first; a failure after that stops at the
// failing step and leaves the steps before it applied.
func (c *Core) Reconcile(s State) error {
	if err := Check(s); err != nil {
		return err
	}
	cur := c.Snapshot()

	keepUsers := map[string]bool{}
	for _, u := range s.Users {
		keepUsers[u.Name] = true
		if i := slices.IndexFunc(cur.Users, func(v User) bool { return v.Name == u.Name }); i >= 0 && sameUser(cur.Users[i], u) {
			continue
		}
		// A key may move between users; free it first.
		for _, v := range cur.Users {
			if v.Key == u.Key && v.Name != u.Name && !keepUsers[v.Name] {
				if err := c.DeleteUser(v.Name); err != nil {
					return err
				}
			}
		}
		if err := c.PutUser(u); err != nil {
			return fmt.Errorf("user %q: %w", u.Name, err)
		}
	}
	for _, u := range cur.Users {
		if !keepUsers[u.Name] {
			if err := c.DeleteUser(u.Name); err != nil && !isNotFound(err) {
				return err
			}
		}
	}

	if err := reconcileModules(cur.Outbounds, s.Outbounds, c.PutOutbound, nil); err != nil {
		return fmt.Errorf("outbound %w", err)
	}
	if err := c.PutRoutes(s.Routes); err != nil {
		return err
	}
	if err := reconcileModules(cur.Outbounds, s.Outbounds, nil, c.DeleteOutbound); err != nil {
		return fmt.Errorf("outbound %w", err)
	}
	if err := reconcileModules(cur.Inbounds, s.Inbounds, nil, c.DeleteInbound); err != nil {
		return fmt.Errorf("inbound %w", err)
	}
	if err := reconcileModules(cur.Inbounds, s.Inbounds, c.PutInbound, nil); err != nil {
		return fmt.Errorf("inbound %w", err)
	}
	return nil
}

// reconcileModules puts new and changed modules when put is set and
// deletes missing ones when del is set.
func reconcileModules(cur, want []Module, put func(Module) error, del func(string) error) error {
	if put != nil {
		for _, m := range want {
			i := slices.IndexFunc(cur, func(v Module) bool { return v.Tag == m.Tag })
			if i >= 0 && sameModule(cur[i], m) {
				continue
			}
			if err := put(m); err != nil {
				return fmt.Errorf("%q: %w", m.Tag, err)
			}
		}
	}
	if del != nil {
		for _, m := range cur {
			if !slices.ContainsFunc(want, func(v Module) bool { return v.Tag == m.Tag }) {
				if err := del(m.Tag); err != nil {
					return fmt.Errorf("%q: %w", m.Tag, err)
				}
			}
		}
	}
	return nil
}

func sameUser(a, b User) bool {
	ea, eb := a.Expires, b.Expires
	a.Expires, b.Expires = eb, eb
	return a == b && ea.Equal(eb)
}

func sameModule(a, b Module) bool {
	return a.Type == b.Type && bytes.Equal(compact(a.Settings), compact(b.Settings))
}

func compact(raw json.RawMessage) []byte {
	if len(raw) == 0 || string(raw) == "null" {
		return []byte("{}")
	}
	var v any
	if json.Unmarshal(raw, &v) != nil {
		return raw
	}
	out, _ := json.Marshal(v) // sorts object keys
	return out
}

func isNotFound(err error) bool { return errors.Is(err, ErrNotFound) }
