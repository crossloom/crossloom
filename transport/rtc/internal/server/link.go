package server

import (
	"context"
	"fmt"

	"github.com/crossloom/crossloom/transport/rtc/internal/mux"

	"github.com/crossloom/crossloom/transport/rtc/internal/logger"
	"github.com/crossloom/crossloom/transport/rtc/internal/muxconn"
	"github.com/crossloom/crossloom/transport/rtc/internal/transport"
	"github.com/crossloom/crossloom/transport/rtc/internal/tunnelcore"
)

func (s *Server) bringUpLink(ctx context.Context, cfg Config, cancel context.CancelFunc) error {
	s.baseCtx = ctx
	linkCfg := tunnelcore.BuildTransportConfig(cfg.LinkConfig, s.linkRole())
	ln, err := transport.New(ctx, cfg.Transport, linkCfg)
	if err != nil {
		return fmt.Errorf("failed to create transport: %w", err)
	}
	s.ln = ln
	if peerLn, ok := ln.(transport.PeerTransport); ok && peerLn.SupportsPeerRouting() {
		s.peerLn = peerLn
	}
	ln.SetEndedCallback(func(reason string) {
		logger.Infof("Server link reported conference end: %s", reason)
		cancel()
	})
	ln.SetShouldReconnect(func() bool { return ctx.Err() == nil })
	ln.SetReconnectCallback(func() {
		if ctx.Err() == nil {
			s.handleReconnect(ctx)
		}
	})
	if reporter, ok := ln.(transport.LinkLossReporter); ok {
		reporter.SetLinkLostHandler(func(reason string) {
			logger.Warnf("Server link lost: %s - the carrier rejoins", reason)
		})
	}
	logger.Infof("Connecting transport=%s provider=%s ...", cfg.Transport, cfg.Provider)
	if s.peerLn == nil {
		s.installSession()
	} else {
		s.installControlSession(ctx)
	}
	if err := ln.Connect(ctx); err != nil {
		return fmt.Errorf("failed to connect link: %w", err)
	}
	logger.Infof("Link connected")
	s.logPeersLine()
	s.goTracked(func() { ln.WatchConnection(ctx) })
	return nil
}

func (s *Server) installSession() {
	group := s.linkGroup(s.baseCtx)
	pair, err := tunnelcore.NewSessionPairGrouped(s.ln, group, tunnelcore.ServerRole)
	if pair == nil {
		logger.Warnf("smux server init failed: %v", err)
		return
	}
	if err != nil {
		logger.Warnf("control smux server init failed: %v", err)
	}
	s.sessMu.Lock()
	s.installPairLocked(pair, group)
	s.sessMu.Unlock()
	s.state.broadcast()
	if pair.HasIsolatedControl() {
		control := pair.ControlSession
		s.goTracked(func() { s.acceptSingletonHandshake(s.baseCtx, control) })
	}
}

func (s *Server) installControlSession(ctx context.Context) {
	if peerControl, ok := s.ln.(transport.PeerControlPlane); ok {
		s.installPeerControlPlane(peerControl)
		return
	}
	group := s.linkGroup(ctx)
	conn, session, err := tunnelcore.NewControlSessionGrouped(s.ln, group, tunnelcore.ServerRole)
	if err != nil {
		logger.Warnf("control smux server init failed (peer-routing): %v", err)
		return
	}
	if conn == nil {
		// correct, and it looks like a bug: a transport with no control channel
		// of its own has nothing to build a shared control session on, and
		// needs none
		return
	}
	s.sessMu.Lock()
	s.group = group
	s.controlConn = conn
	s.controlSess = session
	s.sessMu.Unlock()
	s.goTracked(func() { s.acceptSingletonHandshake(ctx, session) })
}

func (s *Server) reconnectLink(reason string) {
	if s.ln != nil {
		s.ln.Reconnect(reason)
	}
}

func (s *Server) handleReconnect(ctx context.Context) {
	logger.Infof("server reconnect reason=provider - tearing down smux session")
	if s.peerLn != nil {
		s.reinstallPeerRouting(ctx)
		return
	}
	s.sessMu.RLock()
	current := s.session
	s.sessMu.RUnlock()
	s.reinstallSession(ctx, current)
}

func (s *Server) reinstallSession(ctx context.Context, dead *mux.Session) {
	s.reinstallSessionFor(ctx, dead, "reconnect")
}

// reinstallSession, reporting the session it replaces closed for reason
func (s *Server) reinstallSessionFor(ctx context.Context, dead *mux.Session, reason string) {
	if s.peerLn != nil {
		s.reinstallPeerRouting(ctx)
		return
	}
	s.reinstallMu.Lock()
	defer s.reinstallMu.Unlock()
	// whoever asks for a session that was replaced while it waited for the lock
	// must not close the one that replaced it
	if s.replaced(dead) {
		return
	}
	s.sessMu.RLock()
	if s.pair != nil {
		_ = s.pair.Close()
	} else {
		if s.conn != nil {
			_ = s.conn.Close()
		}
		if s.controlConn != nil {
			_ = s.controlConn.Close()
		}
	}
	s.sessMu.RUnlock()
	// a fresh group per generation: the peer that comes back may hold another
	// key than the one that left
	group := s.linkGroup(ctx)
	replacement, err := tunnelcore.NewSessionPairGrouped(s.ln, group, tunnelcore.ServerRole)
	if replacement == nil {
		logger.Warnf("smux server re-init failed: %v", err)
		return
	}
	if err != nil {
		logger.Warnf("control smux server re-init failed: %v", err)
	}
	if !s.swapSession(dead, replacement, group, reason) {
		return
	}
	if replacement.HasIsolatedControl() {
		control := replacement.ControlSession
		s.goTracked(func() { s.acceptSingletonHandshake(ctx, control) })
	}
}

type peerRoutingTeardown struct {
	pair           *tunnelcore.SessionPair
	conn           *muxconn.Conn
	session        *mux.Session
	controlConn    *muxconn.Conn
	controlSession *mux.Session
	controlStream  *mux.Stream
	controlStop    context.CancelFunc
	peers          map[string]*peerSession
	sessionID      string
}

func (s *Server) reinstallPeerRouting(ctx context.Context) {
	s.reinstallMu.Lock()
	defer s.reinstallMu.Unlock()
	teardown := s.detachPeerRouting()
	s.closePeerRouting(teardown)
	s.installControlSession(ctx)
}

func (s *Server) detachPeerRouting() peerRoutingTeardown {
	s.sessMu.Lock()
	defer s.sessMu.Unlock()
	teardown := peerRoutingTeardown{
		pair: s.pair, conn: s.conn, session: s.session,
		controlConn: s.controlConn, controlSession: s.controlSess,
		controlStream: s.controlStrm, controlStop: s.controlStop,
		peers: s.peerSessions, sessionID: s.sessionID,
	}
	s.peerSessions = make(map[string]*peerSession)
	s.pair, s.conn, s.session, s.group = nil, nil, nil, nil
	s.controlConn, s.controlSess = nil, nil
	s.controlStrm, s.controlStop = nil, nil
	s.sessionID = ""
	return teardown
}

func (s *Server) closePeerRouting(teardown peerRoutingTeardown) {
	tunnelcore.NotifyControlClose(teardown.controlStream)
	if teardown.controlStop != nil {
		teardown.controlStop()
	}
	if teardown.controlStream != nil {
		_ = teardown.controlStream.Close()
	}
	closeServerPair(teardown.pair, teardown.session, teardown.controlSession)
	if teardown.pair == nil {
		if teardown.conn != nil {
			_ = teardown.conn.Close()
		}
		if teardown.controlConn != nil {
			_ = teardown.controlConn.Close()
		}
	}
	if teardown.sessionID != "" {
		s.trackPeerClose(teardown.sessionID, "reconnect")
	}
	s.closePeers(teardown.peers, func(peer *peerSession) {
		s.closePeerSession(peer, "reconnect")
		s.retirePeer(peer.peerID)
	})
	s.closeAllUDPFlows()
}

func (s *Server) staleReinstall(dead *mux.Session) bool {
	return dead != nil && dead != s.session && dead != s.controlSess
}

func (s *Server) swapSession(
	dead *mux.Session,
	replacement *tunnelcore.SessionPair,
	group *muxconn.PinGroup,
	reason string,
) bool {
	s.sessMu.Lock()
	if s.peerLn != nil {
		s.sessMu.Unlock()
		_ = replacement.Close()
		return false
	}
	if s.staleReinstall(dead) {
		s.sessMu.Unlock()
		_ = replacement.Close()
		return false
	}
	oldPair := s.pair
	oldSession := s.session
	oldControlSession := s.controlSess
	oldControl := s.controlStrm
	oldControlStop := s.controlStop
	oldSessionID := s.sessionID
	s.installPairLocked(replacement, group)
	s.controlStrm = nil
	s.controlStop = nil
	s.sessionID = ""
	s.sessMu.Unlock()
	s.state.broadcast()
	if oldControlStop != nil {
		oldControlStop()
	}
	closeServerPair(oldPair, oldSession, oldControlSession)
	if oldControl != nil {
		_ = oldControl.Close()
	}
	if oldSessionID != "" {
		s.trackPeerClose(oldSessionID, reason)
	}
	s.closeAllUDPFlows()
	return true
}

func closeServerPair(pair *tunnelcore.SessionPair, session, controlSession *mux.Session) {
	if pair != nil {
		_ = pair.Close()
		return
	}
	if session != nil {
		_ = session.Close()
	}
	if controlSession != nil && controlSession != session {
		_ = controlSession.Close()
	}
}

func (s *Server) installPairLocked(pair *tunnelcore.SessionPair, group *muxconn.PinGroup) {
	s.pair = pair
	s.group = group
	s.conn = pair.DataConn
	s.session = pair.DataSession
	s.controlConn = pair.ControlConn
	if pair.HasIsolatedControl() {
		s.controlSess = pair.ControlSession
		return
	}
	s.controlSess = nil
}

func (s *Server) closeSession() {
	s.sessMu.Lock()
	pair := s.pair
	session := s.session
	controlSession := s.controlSess
	conn := s.conn
	controlConn := s.controlConn
	control := s.controlStrm
	controlStop := s.controlStop
	peers := s.peerSessions
	oldSessionID := s.sessionID
	s.peerSessions = make(map[string]*peerSession)
	s.pair, s.session, s.controlSess = nil, nil, nil
	s.conn, s.controlConn, s.group = nil, nil, nil
	s.controlStrm, s.controlStop = nil, nil
	s.sessionID = ""
	s.sessMu.Unlock()
	s.state.broadcast()
	if controlStop != nil {
		controlStop()
	}
	tunnelcore.NotifyControlClose(control)
	if pair != nil {
		_ = pair.Close()
	} else {
		closeServerPair(nil, session, controlSession)
		if conn != nil {
			_ = conn.Close()
		}
		if controlConn != nil {
			_ = controlConn.Close()
		}
	}
	if oldSessionID != "" {
		s.trackPeerClose(oldSessionID, "closed")
	}
	s.closePeers(peers, func(peer *peerSession) {
		s.closePeerSession(peer, "closed")
	})
	s.closeAllUDPFlows()
}

func (s *Server) onData(data []byte) {
	s.sessMu.RLock()
	conn := s.conn
	s.sessMu.RUnlock()
	tunnelcore.PushData(conn, data)
}

func (s *Server) shutdown() {
	if s.done != nil {
		s.doneOnce.Do(func() { close(s.done) })
	}
	s.closeSession()
	if s.ln != nil {
		_ = s.ln.Close()
	}
}

func (s *Server) linkRole() tunnelcore.LinkRoleConfig {
	return tunnelcore.LinkRoleConfig{
		OnData: s.onData, OnPeerData: s.onPeerData,
		OnDatagram: s.onDatagram, OnPeerDatagram: s.onPeerDatagram,
	}
}
