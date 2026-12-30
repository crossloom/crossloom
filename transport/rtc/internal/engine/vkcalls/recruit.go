package vkcalls

import (
	"context"
	"fmt"
	"time"

	"github.com/crossloom/crossloom/transport/rtc/internal/logger"
)

// a fresh VK room keeps its first participants in DIRECT
const (
	// how many guests the engine adds besides itself
	maxRecruits = 2
	// lets the waiting peer join first, so its own connection already counts
	// toward the three
	recruitFirstDelay = 2 * time.Second
	// spaces the joins: the flip lands on a join, and a burst buys nothing
	recruitNextDelay = 3 * time.Second
)

// joins signaling-only guests until done closes (the main socket saw the
// switch, or gave up), at most maxRecruits of them
func (s *Session) recruitGuests(ctx context.Context, done <-chan struct{}) {
	if s.cfg.Refresh == nil {
		// without a credential issuer there is nothing to join with; the wait
		// stands on its own
		return
	}
	var guests []*signalingClient
	defer func() {
		for _, guest := range guests {
			guest.close()
		}
	}()
	delay := recruitFirstDelay
	for range maxRecruits {
		if !recruitPause(ctx, done, delay) {
			return
		}
		delay = recruitNextDelay
		guest, err := s.recruitOne(ctx)
		if err != nil {
			logger.Debugf("vkcalls: guest recruit: %v", err)
			continue
		}
		guests = append(guests, guest)
		logger.Debugf("vkcalls: recruited a signaling-only guest to flip the fresh room to SERVER")
	}
	<-doneOrContext(ctx, done)
}

// issues a fresh guest's credentials, joins its signaling socket and holds it
// open
func (s *Session) recruitOne(ctx context.Context) (*signalingClient, error) {
	creds, err := s.cfg.Refresh(ctx)
	if err != nil {
		return nil, fmt.Errorf("guest credentials: %w", err)
	}
	guest, err := dialSignaling(ctx, creds.URL, s.profile, s.cfg.Resolver)
	if err != nil {
		return nil, err
	}
	if _, err = guest.awaitJoin(ctx); err != nil {
		guest.close()
		return nil, fmt.Errorf("guest join: %w", err)
	}
	go guest.drainNotifications()
	return guest, nil
}

// waits d, or ends early when the wait is over
func recruitPause(ctx context.Context, done <-chan struct{}, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-done:
		return false
	case <-ctx.Done():
		return false
	}
}

// what a recruiter out of guests blocks on
func doneOrContext(ctx context.Context, done <-chan struct{}) <-chan struct{} {
	if ctxDone := ctx.Done(); ctxDone != nil {
		merged := make(chan struct{})
		go func() {
			select {
			case <-done:
			case <-ctxDone:
			}
			close(merged)
		}()
		return merged
	}
	return done
}
