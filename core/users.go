package core

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/crossloom/crossloom/pkg/crossloom"
	"golang.org/x/time/rate"
)

// Errors for connections refused or ended by a user limit. All of them
// match crossloom.ErrRejected.
var (
	ErrExpired        = fmt.Errorf("%w: user expired", crossloom.ErrRejected)
	ErrQuota          = fmt.Errorf("%w: quota exceeded", crossloom.ErrRejected)
	ErrMaxConnections = fmt.Errorf("%w: too many connections", crossloom.ErrRejected)
)

// UserStatus is a user with its usage.
type UserStatus struct {
	User
	// Used counts bytes in both directions toward Quota. It survives
	// changes to the user but not a restart; set it with SetUsed.
	Used        uint64 `json:"used"`
	Connections int64  `json:"connections"`
}

// account is the live side of a user. It outlives changes to the user,
// so usage and open connections stay attached to it.
type account struct {
	limits atomic.Pointer[limits]
	used   atomic.Uint64
	active atomic.Int64

	mu    sync.Mutex
	timer *time.Timer
}

type limits struct {
	User
	up, down *rate.Limiter
}

func newLimiter(bps uint64) *rate.Limiter {
	if bps == 0 {
		return nil
	}
	// The bucket holds one second of traffic.
	return rate.NewLimiter(rate.Limit(bps), int(min(bps, 1<<30)))
}

func (a *account) stopTimer() {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.timer != nil {
		a.timer.Stop()
		a.timer = nil
	}
}

// acquire admits a new connection.
func (a *account) acquire() error {
	l := a.limits.Load()
	if !l.Expires.IsZero() && !time.Now().Before(l.Expires) {
		return ErrExpired
	}
	if l.Quota > 0 && a.used.Load() >= l.Quota {
		return ErrQuota
	}
	if n := a.active.Add(1); l.MaxConnections > 0 && n > int64(l.MaxConnections) {
		a.active.Add(-1)
		return ErrMaxConnections
	}
	return nil
}

func (a *account) release() { a.active.Add(-1) }

// take accounts n bytes and waits for the rate limit. down is the
// direction toward the client.
func (a *account) take(ctx context.Context, n int, down bool) error {
	l := a.limits.Load()
	used := a.used.Add(uint64(n))
	if l.Quota > 0 && used > l.Quota {
		return ErrQuota
	}
	lim := l.up
	if down {
		lim = l.down
	}
	if lim == nil {
		return nil
	}
	for n > 0 {
		chunk := min(n, lim.Burst())
		if err := lim.WaitN(ctx, chunk); err != nil {
			return err
		}
		n -= chunk
	}
	return nil
}

func (c *Core) status(a *account) UserStatus {
	return UserStatus{User: a.limits.Load().User, Used: a.used.Load(), Connections: a.active.Load()}
}

func (c *Core) Users() []UserStatus {
	s := c.live.Load()
	out := make([]UserStatus, 0, len(s.users))
	for _, name := range slices.Sorted(maps.Keys(s.users)) {
		out = append(out, c.status(s.users[name]))
	}
	return out
}

func (c *Core) User(name string) (UserStatus, error) {
	a, ok := c.live.Load().users[name]
	if !ok {
		return UserStatus{}, fmt.Errorf("user %q: %w", name, ErrNotFound)
	}
	return c.status(a), nil
}

func usersOf(s *snapshot) []User {
	out := make([]User, 0, len(s.users))
	for _, name := range slices.Sorted(maps.Keys(s.users)) {
		out = append(out, s.users[name].limits.Load().User)
	}
	return out
}

// PutUser creates or changes a user. Usage and open connections carry
// over; new limits apply to them at once. Lowering a limit below current
// usage does not close connections, except that an expiry in the past
// closes them all.
func (c *Core) PutUser(u User) error {
	if u.Name == "" {
		return errors.New("user name is required")
	}
	if len(u.Key) == 0 || len(u.Key) > 255 {
		return errors.New("user key must be 1 to 255 bytes")
	}
	if u.MaxConnections < 0 {
		return errors.New("max_connections must not be negative")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	s := c.live.Load()
	if owner, ok := s.keys[u.Key]; ok && owner.limits.Load().Name != u.Name {
		return fmt.Errorf("%w: key belongs to user %q", ErrConflict, owner.limits.Load().Name)
	}
	n := s.clone()
	a, ok := n.users[u.Name]
	if ok {
		delete(n.keys, a.limits.Load().Key)
	} else {
		a = &account{}
	}
	l := &limits{User: u, up: newLimiter(u.UpRate), down: newLimiter(u.DownRate)}
	if old := a.limits.Load(); old != nil {
		// Keep a limiter whose rate did not change, with its bucket state.
		if old.UpRate == u.UpRate {
			l.up = old.up
		}
		if old.DownRate == u.DownRate {
			l.down = old.down
		}
	}
	a.limits.Store(l)
	n.users[u.Name], n.keys[u.Key] = a, a
	c.live.Store(n)

	a.stopTimer()
	if !u.Expires.IsZero() {
		a.mu.Lock()
		a.timer = time.AfterFunc(time.Until(u.Expires), func() {
			c.CloseConnections(Filter{User: u.Name})
		})
		a.mu.Unlock()
	}
	return nil
}

// SetUsed sets a user's usage, for example to restore it after a restart
// or to start a new billing period.
func (c *Core) SetUsed(name string, used uint64) error {
	a, ok := c.live.Load().users[name]
	if !ok {
		return fmt.Errorf("user %q: %w", name, ErrNotFound)
	}
	a.used.Store(used)
	return nil
}

// DeleteUser removes a user. Open connections are not touched.
func (c *Core) DeleteUser(name string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	s := c.live.Load()
	a, ok := s.users[name]
	if !ok {
		return fmt.Errorf("user %q: %w", name, ErrNotFound)
	}
	n := s.clone()
	delete(n.users, name)
	delete(n.keys, a.limits.Load().Key)
	c.live.Store(n)
	a.stopTimer()
	return nil
}
