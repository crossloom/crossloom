package server

// the server's side of a session's own keys (handshake/session.go,
// muxconn/session.go)

import (
	"context"

	"github.com/crossloom/crossloom/transport/rtc/internal/mux"

	"github.com/crossloom/crossloom/transport/rtc/internal/handshake"
	"github.com/crossloom/crossloom/transport/rtc/internal/logger"
	"github.com/crossloom/crossloom/transport/rtc/internal/muxconn"
)

// the reason a session is closed with when its client started another under the
// same identity
const closeReasonRestarted = "restarted"

// what a hello read on a conn of group is answered with
func (s *Server) terms(group *muxconn.PinGroup) handshake.Terms {
	terms := handshake.Terms{PeerID: s.localPeerID(), Identity: s.identity}
	if group == nil {
		return terms
	}
	terms.Agree = func(share *handshake.Share) bool {
		entry := group.Pinned()
		if entry == nil {
			return false
		}
		keys, err := entry.Keys.Session(share.Shared, share.Salt)
		if err != nil {
			logger.Warnf("session keys: %v", err)
			return false
		}
		return group.Offer(keys)
	}
	return terms
}

func (s *Server) currentGroup() *muxconn.PinGroup {
	s.sessMu.RLock()
	defer s.sessMu.RUnlock()
	return s.group
}

// builds the pin group of a single-link session generation
func (s *Server) linkGroup(ctx context.Context) *muxconn.PinGroup {
	group := muxconn.NewPinGroupFrom(s.ring)
	group.SetLeftHandler(func(control bool, frames []byte) {
		if s.linkLeft(ctx, group) && frames != nil {
			s.pushLink(group, control, frames)
		}
	})
	return group
}

// has the peer session of group on peerID replaced when the client there leaves
// it
func (s *Server) watchPeerGroup(peerID string, group *muxconn.PinGroup) {
	group.SetLeftHandler(func(control bool, frames []byte) {
		if s.peerClientLeft(peerID, group) && frames != nil {
			s.pushPeer(peerID, group, control, frames)
		}
	})
}

// ends the session a routed peer's client has left, without a word to it
func (s *Server) peerClientLeft(peerID string, group *muxconn.PinGroup) bool {
	s.sessMu.RLock()
	peer := s.peerSessions[peerID]
	s.sessMu.RUnlock()
	if peer == nil || peer.group != group {
		return false
	}
	logger.Infof("server: peer %s left its session - ready for a new one", peerID)
	s.endPeer(peer, closeReasonRestarted, false)
	s.closePeerUDPFlows(peerID)
	return true
}

// peerClientLeft for a server that does not route peers: the one session is
// replaced
func (s *Server) linkLeft(ctx context.Context, group *muxconn.PinGroup) bool {
	s.sessMu.Lock()
	if s.group != group {
		s.sessMu.Unlock()
		return false
	}
	session, sessionID, stop := s.session, s.sessionID, s.controlStop
	if session == nil {
		session = s.controlSess
	}
	s.sessionID, s.controlStop = "", nil
	s.sessMu.Unlock()
	logger.Infof("server: the client left its session - ready for a new one")
	if stop != nil {
		stop()
	}
	if sessionID != "" {
		s.trackPeerClose(sessionID, closeReasonRestarted)
	}
	s.reinstallSessionFor(ctx, session, closeReasonRestarted)
	return true
}

// reports whether session is one the single link no longer runs
func (s *Server) replaced(session *mux.Session) bool {
	s.sessMu.RLock()
	defer s.sessMu.RUnlock()
	return session != nil && session != s.session && session != s.controlSess
}

// gives the frames a returning client announced itself with to a new session of
// its peer, on the key they opened under, left's
func (s *Server) pushPeer(peerID string, left *muxconn.PinGroup, control bool, frames []byte) {
	var peer *peerSession
	var conn *muxconn.Conn
	if control {
		if peer = s.getOrCreatePeerControlSession(peerID); peer != nil {
			conn, _ = peer.controlPlane()
		}
	} else if peer = s.getPeerSession(peerID); peer != nil {
		conn = peer.dataConn()
	}
	if conn != nil && peer.group.PairAs(left) {
		conn.PushOpened(frames)
	}
}

func (s *Server) pushLink(left *muxconn.PinGroup, control bool, frames []byte) {
	s.sessMu.RLock()
	conn, group := s.conn, s.group
	if control {
		conn = s.controlConn
	}
	s.sessMu.RUnlock()
	if conn != nil && group.PairAs(left) {
		conn.PushOpened(frames)
	}
}
