package core

import (
	"errors"
	"fmt"

	"github.com/crossloom/crossloom/pkg/crossloom"
)

// Check validates a state without starting anything: modules are built
// and closed again, so no socket is opened and no device is created.
func Check(s State) error {
	names, keys := map[string]bool{}, map[string]bool{}
	for i, u := range s.Users {
		switch {
		case u.Name == "":
			return fmt.Errorf("users[%d]: name is required", i)
		case len(u.Key) == 0 || len(u.Key) > 255:
			return fmt.Errorf("users[%d]: key must be 1 to 255 bytes", i)
		case names[u.Name]:
			return fmt.Errorf("users[%d]: duplicate name %q", i, u.Name)
		case keys[u.Key]:
			return fmt.Errorf("users[%d]: duplicate key", i)
		case u.MaxConnections < 0:
			return fmt.Errorf("users[%d]: max_connections must not be negative", i)
		}
		names[u.Name], keys[u.Key] = true, true
	}
	outbounds := map[string]bool{}
	for i, m := range s.Outbounds {
		if err := checkModule(m, outbounds, func() (interface{ Close() error }, error) {
			return crossloom.NewOutbound(m.spec())
		}); err != nil {
			return fmt.Errorf("outbounds[%d]: %w", i, err)
		}
	}
	rules, err := compileRules(s.Routes)
	if err != nil {
		return err
	}
	for i, r := range rules {
		if !outbounds[r.outbound] {
			return fmt.Errorf("routes[%d]: no outbound %q", i, r.outbound)
		}
	}
	inbounds := map[string]bool{}
	for i, m := range s.Inbounds {
		if err := checkModule(m, inbounds, func() (interface{ Close() error }, error) {
			return crossloom.NewInbound(m.spec())
		}); err != nil {
			return fmt.Errorf("inbounds[%d]: %w", i, err)
		}
	}
	return nil
}

func checkModule(m Module, seen map[string]bool, build func() (interface{ Close() error }, error)) error {
	if m.Tag == "" {
		return errors.New("tag is required")
	}
	if seen[m.Tag] {
		return fmt.Errorf("duplicate tag %q", m.Tag)
	}
	seen[m.Tag] = true
	inst, err := build()
	if err != nil {
		return fmt.Errorf("%q: %w", m.Tag, err)
	}
	return inst.Close()
}
