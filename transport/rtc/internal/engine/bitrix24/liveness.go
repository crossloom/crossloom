package bitrix24

import (
	"context"
	"fmt"
	"time"

	authbx "github.com/crossloom/crossloom/transport/rtc/internal/auth/bitrix24"
	"github.com/crossloom/crossloom/transport/rtc/internal/logger"
)

// every way a call ends, as the log says it
const (
	lostSocket = "socket closed"
	lostLeave  = "leave"
	lostSilent = "signal silent"
	lostICE    = "ice failed"
	// the server closing a peer connection under a live signalling socket,
	// which leaves no ICE to fail
	lostClosed = "peer closed"
	lostHost   = "host left"
	// a frame this end could not act on
	lostSignalling = "bad signal"

	// names what a quiet signalling socket is measured by
	silenceRule = silencePong
	silencePong = "pong"

	defaultSilence = 30 * time.Second
	// how long after a join a newcomer is left to the hello the client still
	// repeats
	helloRun = 16 * time.Second

	// the server's word that somebody else joined with this end's own
	// credentials
	reasonReplaced = "SIGNALING_SESSION_REPLACED"
)

// the one way the end of an attempt is heard
func (s *Session) lost(c *call, reason string, err error) {
	if c.plane.Done() {
		return
	}
	first, live := c.fail(err)
	if !first || !live || s.closed.Load() || c.n != s.attempt() {
		return
	}
	logger.Infof("bitrix24: rejoining: %s", reason)
	s.Request(s.closed.Load(), false)
}

func (s *Session) onLeave(c *call, reason string) {
	if reason == reasonReplaced && c.joined() {
		s.replaced.Store(true)
	}
	s.lost(c, lostLeave, errLeft)
}

// the roster's word that a member is gone
func (s *Session) onDepart(sid string) {
	c := s.cur.Load()
	if s.role != authbx.RoleGuest || c == nil || c.plane.Confirmed() != sid {
		return
	}
	s.lost(c, lostHost, errHostLeft)
}

func (s *Session) onArrive(string) {
	c := s.cur.Load()
	if s.role != authbx.RoleGuest || !s.met.Load() || c == nil || !c.healthy() || c.plane.Confirmed() != "" {
		return
	}
	asked, now := s.asked.Load(), s.age()
	if now-asked < int64(helloRun) || !s.asked.CompareAndSwap(asked, now) {
		return
	}
	logger.Infof("bitrix24: somebody came: asking for the host again")
	s.NotifyReconnect()
}

// binds the session to the peer the handshake settled on
func (s *Session) ConfirmPeer(peerID string) error {
	if err := s.Lanes.ConfirmPeer(peerID); err != nil {
		return err
	}
	s.met.Store(true)
	return nil
}

// how long the session has existed, which no clock change touches
func (s *Session) age() int64 { return int64(s.now().Sub(s.born)) }

// ends an attempt whose server has stopped talking
func (s *Session) watchSilence(c *call, sig *signal, timeout time.Duration) {
	if silenceRule != silencePong {
		return
	}
	if timeout <= 0 {
		timeout = defaultSilence
	}
	ticker := time.NewTicker(timeout / 4)
	defer ticker.Stop()
	for {
		select {
		case <-sig.done:
			return
		case <-ticker.C:
			if sig.silentFor() > timeout {
				s.lost(c, lostSilent, errSilent)
				return
			}
		}
	}
}

func (s *Session) join(ctx context.Context, refresh bool) error {
	if err := s.tryJoin(ctx, refresh); err != nil {
		return err
	}
	s.pace.joined()
	return nil
}

// waits for d unless ctx or the session ends first
func (s *Session) pause(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("bitrix24: rejoin cancelled: %w", ctx.Err())
	case <-s.closeCh:
		return ErrSessionClosed
	}
}
