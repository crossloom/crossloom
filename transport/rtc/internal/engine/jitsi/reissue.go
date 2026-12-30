package jitsi

import (
	"context"
	"fmt"
	"strings"
	"time"
)

// bounds one issue of fresh credentials
const credentialRefreshTimeout = 15 * time.Second

// asks the session's Refresh for credentials before a join and replaces host,
// room and signalling URL with them
func (s *Session) refreshCredentials(ctx context.Context) error {
	if s.refresh == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, credentialRefreshTimeout)
	defer cancel()
	creds, err := s.refresh(ctx)
	if err != nil {
		return s.withhold(fmt.Errorf("jitsi: credentials: %w", err))
	}
	host := normaliseHost(creds.URL)
	if host == "" {
		return fmt.Errorf("jitsi: credentials: %w", ErrHostRequired)
	}
	room := strings.TrimSpace(creds.Extra[credentialKeyRoom])
	if room == "" {
		return fmt.Errorf("jitsi: credentials: %w", ErrRoomRequired)
	}
	signal := strings.TrimSpace(creds.Extra[credentialKeySignal])
	if err := checkSignalURL(signal); err != nil {
		return s.withhold(fmt.Errorf("jitsi: credentials: %w", err))
	}
	// a refresh never turns a plain session into a Talk one or back
	if _, _, current := s.target(); (current == "") != (signal == "") {
		return s.withhold(fmt.Errorf("jitsi: credentials: %w", ErrSignalURL))
	}
	s.credMu.Lock()
	s.host, s.room, s.signalURL = host, room, signal
	s.credMu.Unlock()
	return nil
}

// the host, room and signalling URL the next join uses, the one reader of the
// three while a refresh may replace them
func (s *Session) target() (string, string, string) {
	s.credMu.RLock()
	defer s.credMu.RUnlock()
	return s.host, s.room, s.signalURL
}
