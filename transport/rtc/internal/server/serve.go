package server

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/crossloom/crossloom/transport/rtc/internal/mux"
	"github.com/crossloom/crossloom/transport/rtc/internal/uuid"

	"github.com/crossloom/crossloom/transport/rtc/internal/framing"
	"github.com/crossloom/crossloom/transport/rtc/internal/handshake"
	"github.com/crossloom/crossloom/transport/rtc/internal/logger"
	"github.com/crossloom/crossloom/transport/rtc/internal/muxconn"
	"github.com/crossloom/crossloom/transport/rtc/internal/transport"
	"github.com/crossloom/crossloom/transport/rtc/internal/tunnelcore"
)

type stateGate struct {
	mu sync.Mutex
	ch chan struct{}
}

func (g *stateGate) wait() <-chan struct{} {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.ch == nil {
		g.ch = make(chan struct{})
	}
	return g.ch
}

func (g *stateGate) broadcast() {
	g.mu.Lock()
	ch := g.ch
	g.ch = nil
	g.mu.Unlock()
	if ch != nil {
		close(ch)
	}
}

func waitState(ctx context.Context, changed <-chan struct{}) bool {
	select {
	case <-ctx.Done():
		return false
	case <-changed:
		return true
	}
}

func (s *Server) serve(ctx context.Context) {
	if s.peerLn != nil {
		<-ctx.Done()
		return
	}
	s.serveSingle(ctx)
}

func (s *Server) serveSingle(ctx context.Context) {
	for {
		if contextDone(ctx) {
			return
		}
		changed := s.state.wait()
		s.sessMu.RLock()
		session := s.session
		hasControlConn := s.controlConn != nil
		ready := s.sessionID != ""
		s.sessMu.RUnlock()
		if session == nil || (!ready && hasControlConn) {
			if !waitState(ctx, changed) {
				return
			}
			continue
		}
		if !ready && !s.acceptSingletonHandshake(ctx, session) {
			continue
		}
		stream, err := session.AcceptStream()
		if err != nil {
			if s.handleAcceptError(ctx, session, err) {
				return
			}
			continue
		}
		go s.onStream(s.currentGroup().Key(), tunnelcore.NewStream(stream))
	}
}

func (s *Server) handleAcceptError(ctx context.Context, session *mux.Session, err error) bool {
	if contextDone(ctx) {
		return true
	}
	// a session that was replaced while its accept was waiting ends the accept,
	// and says nothing about the one that runs now
	if s.replaced(session) {
		return false
	}
	hadSession := s.handshakeReady()
	logger.Infof("server: AcceptStream(data) error - reinstalling session: %v", err)
	s.reinstallSession(ctx, session)
	if hadSession {
		s.reconnectLink("liveness")
	}
	return false
}

func (s *Server) currentSessionID() string {
	s.sessMu.RLock()
	defer s.sessMu.RUnlock()
	return s.sessionID
}

func contextDone(ctx context.Context) bool {
	select {
	case <-ctx.Done():
		return true
	default:
		return false
	}
}

func (s *Server) handshakeReady() bool {
	s.sessMu.RLock()
	defer s.sessMu.RUnlock()
	return s.sessionID != ""
}

type handshakeResult struct {
	sessionID string
	deviceID  string
}

// answers the hello on the server's own session, and reinstalls that session
// when the handshake fails
func (s *Server) acceptHandshake(
	ctx context.Context,
	session *mux.Session,
	group *muxconn.PinGroup,
) (*mux.Stream, handshakeResult, bool) {
	stream, result, ok := s.answerHello(ctx, session, group)
	if !ok && ctx.Err() == nil {
		tunnelcore.ResetPeer(s.ln)
		s.reinstallSession(ctx, session)
	}
	return stream, result, ok
}

// answers the hello on the first stream of session that carries one, skipping
// up to maxStaleRetries streams a torn-down session left behind
func (s *Server) answerHello(
	ctx context.Context,
	session *mux.Session,
	group *muxconn.PinGroup,
) (*mux.Stream, handshakeResult, bool) {
	const maxStaleRetries = 3
	for retry := 0; retry <= maxStaleRetries; retry++ {
		stream, err := session.AcceptStream()
		if err != nil {
			if ctx.Err() == nil {
				logger.Infof("server: AcceptStream(control) error: %v", err)
			}
			return nil, handshakeResult{}, false
		}
		_ = stream.SetDeadline(time.Now().Add(handshake.DefaultTimeout))
		hello, sessionID, err := handshake.Accept(stream, s.authHook, s.terms(group))
		_ = stream.SetDeadline(time.Time{})
		if err != nil {
			_ = stream.Close()
			if errors.Is(err, framing.ErrFrameTooLarge) && retry < maxStaleRetries {
				logger.Debugf("handshake: discarding stale stream (attempt %d): %v", retry+1, err)
				continue
			}
			logger.Warnf("handshake failed: %v", err)
			return nil, handshakeResult{}, false
		}
		s.trackPeerOpen(sessionID, hello.DeviceID)
		logger.Infof("session %s opened (device=%s)", sessionID, hello.DeviceID)
		return stream, handshakeResult{sessionID: sessionID, deviceID: hello.DeviceID}, true
	}
	return nil, handshakeResult{}, false
}

func (s *Server) localPeerID() string {
	identity, ok := s.ln.(transport.PeerIdentity)
	if !ok {
		return ""
	}
	return identity.LocalPeerID()
}

func (s *Server) acceptSingletonHandshake(ctx context.Context, session *mux.Session) bool {
	stream, result, ok := s.acceptHandshake(ctx, session, s.currentGroup())
	if !ok {
		return false
	}
	s.sessMu.Lock()
	s.sessionID = result.sessionID
	s.sessMu.Unlock()
	s.state.broadcast()
	s.startControlLoop(ctx, session, stream)
	return true
}

func defaultAuthHook(_ string, _ map[string]any) (string, error) {
	return uuid.New(), nil
}
