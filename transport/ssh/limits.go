package ssh

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"net"
	"net/netip"
	"sync"
	"time"

	"github.com/crossloom/crypto/ssh"
)

// what sshd does against too many connections: MaxStartups, and
// PerSourcePenalties with its default values
type limits struct {
	begin, rate, full int
	penalties         bool

	mu      sync.Mutex
	logins  int // not done yet
	sources map[netip.Addr]*penalty
}

type penalty struct {
	until  time.Time
	active bool
}

const (
	penaltyMin     = 15 * time.Second // nothing happens before that much
	penaltyMax     = 10 * time.Minute
	penaltySources = 65536
)

func newLimits(startups string, penalties bool) (*limits, error) {
	l := &limits{penalties: penalties, sources: map[netip.Addr]*penalty{}}
	if startups == "" {
		return l, nil
	}
	n, err := fmt.Sscanf(startups+"\n", "%d:%d:%d\n", &l.begin, &l.rate, &l.full)
	if err != nil || n != 3 || l.begin < 1 || l.rate < 1 || l.rate > 100 || l.full < l.begin {
		return nil, errors.New("max_startups must be start:rate:full, like 10:30:100")
	}
	return l, nil
}

func source(c net.Conn) netip.Addr {
	a, _ := netip.ParseAddrPort(c.RemoteAddr().String())
	return a.Addr().Unmap()
}

// start is called for a new connection, end when the login is over
func (l *limits) start(c net.Conn) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if p := l.sources[source(c)]; p != nil && p.active && time.Now().Before(p.until) {
		return false
	}
	if l.full > 0 && l.logins >= l.begin {
		if l.logins >= l.full ||
			rand.IntN(100) < l.rate+(100-l.rate)*(l.logins-l.begin)/(l.full-l.begin) {
			return false
		}
	}
	l.logins++
	return true
}

func (l *limits) end(c net.Conn, err error, user string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.logins--
	if err == nil || !l.penalties {
		return
	}
	seconds := time.Duration(1)
	var e *ssh.SSHDError
	var late net.Error
	switch {
	case errors.As(err, &late) && late.Timeout():
		seconds = 10
	case errors.As(err, &e) && (e.Attempted || e.User != "" && e.User != user && e.User != "root"):
		seconds = 5
	}
	now, addr := time.Now(), source(c)
	p := l.sources[addr]
	if p == nil || now.After(p.until) {
		if p == nil && len(l.sources) >= penaltySources {
			l.forget(now)
		}
		p = &penalty{until: now}
		l.sources[addr] = p
	}
	p.until = p.until.Add(seconds * time.Second)
	if last := now.Add(penaltyMax); p.until.After(last) {
		p.until = last
	}
	p.active = p.active || p.until.Sub(now) > penaltyMin
}

// drops what has expired, or else what would expire first
func (l *limits) forget(now time.Time) {
	var first netip.Addr
	for a, p := range l.sources {
		if now.After(p.until) {
			delete(l.sources, a)
		} else if f := l.sources[first]; f == nil || p.until.Before(f.until) {
			first = a
		}
	}
	if len(l.sources) >= penaltySources {
		delete(l.sources, first)
	}
}
