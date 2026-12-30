package server

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/crossloom/crossloom/transport/rtc/internal/mux"

	"github.com/crossloom/crossloom/transport/rtc/internal/control"
	"github.com/crossloom/crossloom/transport/rtc/internal/framing"
	"github.com/crossloom/crossloom/transport/rtc/internal/handshake"
	"github.com/crossloom/crossloom/transport/rtc/internal/logger"
	"github.com/crossloom/crossloom/transport/rtc/internal/muxconn"
	"github.com/crossloom/crossloom/transport/rtc/internal/runtime"
	"github.com/crossloom/crossloom/transport/rtc/internal/transport"
	"github.com/crossloom/crossloom/transport/rtc/internal/tunnelcore"
)

const (
	// bounds how many per-peer stacks the server holds at once
	maxPeerSessions = 128

	// bounds how long a peer session may sit waiting for its handshake before
	// it is released
	peerHandshakeTimeout = 4 * handshake.DefaultTimeout

	// rate-limits the peer-cap warning so a flood of bogus peer IDs cannot turn
	// the log into the outage
	peerLimitWarnInterval = time.Minute
)

type peerStat struct {
	deviceID string
	openedAt time.Time
}

type peerSession struct {
	peerID string
	// the peer's pin group: data and control conns share it, so the key the
	// peer's first record opens under serves both planes
	group         *muxconn.PinGroup
	sessionReady  chan struct{}
	readyOnce     sync.Once
	handshakeOnce sync.Once
	closeOnce     sync.Once
	mu            sync.Mutex
	conn          *muxconn.Conn
	session       *mux.Session
	controlConn   *muxconn.Conn
	controlSess   *mux.Session
	controlStrm   *mux.Stream
	controlStop   context.CancelFunc
	sessionID     string
	deviceID      string
	closed        bool
}

func newPeerSession(peerID string, needsControl bool, group *muxconn.PinGroup) *peerSession {
	peer := &peerSession{peerID: peerID, group: group}
	if needsControl {
		peer.sessionReady = make(chan struct{})
	}
	return peer
}

func (ps *peerSession) signalReady() {
	if ps.sessionReady != nil {
		ps.readyOnce.Do(func() { close(ps.sessionReady) })
	}
}

func (ps *peerSession) startHandshake(start func()) {
	ps.handshakeOnce.Do(start)
}

func (ps *peerSession) sid() string {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	return ps.sessionID
}

func (ps *peerSession) setHandshake(result handshakeResult) bool {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	if ps.closed {
		return false
	}
	ps.sessionID = result.sessionID
	ps.deviceID = result.deviceID
	return true
}

func (ps *peerSession) attachData(conn *muxconn.Conn, session *mux.Session) bool {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	if ps.closed || ps.conn != nil || ps.session != nil {
		return false
	}
	ps.conn = conn
	ps.session = session
	return true
}

func (ps *peerSession) dataConn() *muxconn.Conn {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	return ps.conn
}

func (ps *peerSession) dataSession() *mux.Session {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	return ps.session
}

func (ps *peerSession) controlPlane() (*muxconn.Conn, *mux.Session) {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	return ps.controlConn, ps.controlSess
}

func (ps *peerSession) attachControl(conn *muxconn.Conn, session *mux.Session) bool {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	if ps.closed || ps.controlConn != nil || ps.controlSess != nil {
		return false
	}
	ps.controlConn = conn
	ps.controlSess = session
	return true
}

func (ps *peerSession) setControl(stream *mux.Stream, stop context.CancelFunc) bool {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	if ps.closed {
		return false
	}
	ps.controlStrm = stream
	ps.controlStop = stop
	return true
}

type teardown struct {
	conn        *muxconn.Conn
	session     *mux.Session
	controlConn *muxconn.Conn
	controlSess *mux.Session
	controlStrm *mux.Stream
	controlStop context.CancelFunc
	sessionID   string
}

func (ps *peerSession) closeSnapshot() teardown {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	ps.closed = true
	return teardown{
		conn: ps.conn, session: ps.session, controlConn: ps.controlConn,
		controlSess: ps.controlSess, controlStrm: ps.controlStrm,
		controlStop: ps.controlStop, sessionID: ps.sessionID,
	}
}

// closes the conns a peer's sessions run over
func (t teardown) closeConns() {
	if t.conn != nil {
		_ = t.conn.Close()
	}
	if t.controlConn != nil {
		_ = t.controlConn.Close()
	}
}

func (s *Server) installPeerControlPlane(plane transport.PeerControlPlane) {
	plane.SetControlOnPeerData(s.onPeerControlData)
}

func (s *Server) onPeerControlData(peerID string, data []byte) {
	peer := s.getOrCreatePeerControlSession(peerID)
	if peer == nil {
		return
	}
	if conn, _ := peer.controlPlane(); conn != nil {
		conn.Push(data)
	}
}

func (s *Server) getOrCreatePeerControlSession(peerID string) *peerSession {
	if peerID == "" {
		return nil
	}
	_, supportsControl := s.ln.(transport.PeerControlPlane)
	if !supportsControl {
		return nil
	}
	s.sessMu.Lock()
	peer := s.peerSessions[peerID]
	if peer != nil {
		if conn, _ := peer.controlPlane(); conn != nil {
			s.sessMu.Unlock()
			return peer
		}
	} else {
		if !s.mayAdmitPeerLocked(nil) {
			s.sessMu.Unlock()
			return nil
		}
		peer = newPeerSession(peerID, true, muxconn.NewPinGroupFrom(s.ring))
		s.watchPeerGroup(peerID, peer.group)
	}
	conn := muxconn.NewPeerControlUnboundGrouped(s.ln, peer.group, peerID)
	if conn == nil {
		s.sessMu.Unlock()
		return nil
	}
	session, err := tunnelcore.NewSession(
		conn, tunnelcore.ServerRole, runtime.ControlSmuxConfig(runtime.MaxPayload(s.ln)),
	)
	if err != nil {
		logger.Warnf("control smux init failed for peer %s: %v", peerID, err)
		_ = conn.Close()
		s.sessMu.Unlock()
		return nil
	}
	if !peer.attachControl(conn, session) {
		_ = session.Close()
		_ = conn.Close()
		s.sessMu.Unlock()
		return peer
	}
	s.peerSessions[peerID] = peer
	s.sessMu.Unlock()
	logger.Infof("server: peer control session created peerID=%s", peerID)
	peer.startHandshake(func() {
		s.goTracked(func() { s.acceptPeerHandshake(s.streamContext(), peer) })
		s.goTracked(func() { s.expirePeerHandshake(peer) })
	})
	return peer
}

func (s *Server) expirePeerHandshake(peer *peerSession) {
	timer := time.NewTimer(peerHandshakeTimeout)
	defer timer.Stop()
	select {
	case <-peer.sessionReady:
	case <-s.done:
	case <-timer.C:
		if peer.sid() != "" {
			return
		}
		logger.Infof("server: peer %s did not handshake within %s - releasing control session",
			peer.peerID, peerHandshakeTimeout)
		s.removePeer(peer, "handshake timeout")
	}
}

// reports whether a new per-peer stack may be built
func (s *Server) mayAdmitPeerLocked(existing *peerSession) bool {
	if s.stopping() {
		return false
	}
	if existing != nil {
		return true
	}
	if len(s.peerSessions) >= maxPeerSessions {
		s.warnPeerLimit()
		return false
	}
	return true
}

func (s *Server) warnPeerLimit() {
	now := time.Now().UnixNano()
	last := s.peerLimitWarn.Load()
	if now-last < int64(peerLimitWarnInterval) {
		return
	}
	if !s.peerLimitWarn.CompareAndSwap(last, now) {
		return
	}
	logger.Warnf("server: peer session limit %d reached - refusing new peers", maxPeerSessions)
}

// runs fn on a goroutine shutdown waits for
func (s *Server) goTracked(fn func()) {
	s.sessMu.Lock()
	if s.stopping() {
		s.sessMu.Unlock()
		return
	}
	s.wg.Add(1)
	s.sessMu.Unlock()
	go func() {
		defer s.wg.Done()
		fn()
	}()
}

func (s *Server) onPeerData(peerID string, data []byte) {
	peer := s.getPeerSession(peerID)
	if peer == nil {
		// not in peer-routing mode: fall back to the single data conn
		if s.peerLn == nil {
			s.onData(data)
		}
		return
	}
	conn := peer.dataConn()
	if peer.sessionReady != nil || conn == nil {
		tunnelcore.PushData(conn, data)
		return
	}
	if record := conn.PushSession(data); record != nil {
		s.restartPeer(peer, record)
	}
}

// gives a peer that has started its smux session over a session of its own,
// beginning with record, the new session's first
func (s *Server) restartPeer(peer *peerSession, record []byte) {
	logger.Infof("server: peer %s started its session over - replacing the one it left", peer.peerID)
	s.endPeer(peer, closeReasonRestarted, false)
	group := peer.group
	// a hello under the room key is a new agreement: a group that switched to
	// the old session's keys keeps only its pin
	if group.Switched() {
		group = group.Fresh()
	}
	next := s.peerSessionIn(peer.peerID, group)
	if next == nil {
		return
	}
	if conn := next.dataConn(); conn != nil {
		conn.PushOpened(record)
	}
}

func (s *Server) getPeerSession(peerID string) *peerSession {
	return s.peerSessionIn(peerID, nil)
}

// getPeerSession with the pin group a peer session built from nothing starts in
func (s *Server) peerSessionIn(peerID string, carried *muxconn.PinGroup) *peerSession {
	if peerID == "" || s.peerLn == nil {
		return nil
	}
	s.sessMu.Lock()
	peer := s.peerSessions[peerID]
	if peer == nil {
		s.retireEndedLocked(peerID)
		peer = s.peerSessions[peerID]
	}
	if peer != nil && peer.dataConn() != nil {
		s.sessMu.Unlock()
		return peer
	}
	if !s.mayAdmitPeerLocked(peer) {
		s.sessMu.Unlock()
		return nil
	}
	group := carried
	if group != nil && pinnedOutside(group, s.ring.Ring()) {
		group = nil
	}
	if peer != nil {
		group = peer.group
	}
	if group == nil {
		group = muxconn.NewPinGroupFrom(s.ring)
	}
	conn := muxconn.NewPeerGrouped(s.peerLn, group, peerID)
	session, err := tunnelcore.NewSession(conn, tunnelcore.ServerRole, runtime.SmuxConfigFor(s.ln))
	if err != nil {
		s.sessMu.Unlock()
		logger.Warnf("smux server init failed for peer %s: %v", peerID, err)
		_ = conn.Close()
		return nil
	}
	if peer == nil {
		_, needsControl := s.ln.(transport.PeerControlPlane)
		peer = newPeerSession(peerID, needsControl, group)
		s.watchPeerGroup(peerID, group)
		s.peerSessions[peerID] = peer
	}
	if !peer.attachData(conn, session) {
		_ = session.Close()
		_ = conn.Close()
		s.sessMu.Unlock()
		return peer
	}
	s.sessMu.Unlock()
	s.goTracked(func() { s.servePeer(peer) })
	return peer
}

func (s *Server) acceptPeerHandshake(ctx context.Context, peer *peerSession) {
	const maxStaleRetries = 3
	_, session := peer.controlPlane()
	if session == nil {
		return
	}
	for retry := 0; retry <= maxStaleRetries; retry++ {
		stream, err := session.AcceptStream()
		if err != nil {
			if ctx.Err() == nil {
				logger.Infof("server: AcceptStream(peer control=%s) error: %v", peer.peerID, err)
				s.removePeer(peer, "handshake failed")
			}
			return
		}
		_ = stream.SetDeadline(time.Now().Add(handshake.DefaultTimeout))
		hello, sessionID, err := handshake.Accept(stream, s.authHook, s.terms(peer.group))
		_ = stream.SetDeadline(time.Time{})
		if err != nil {
			_ = stream.Close()
			if errors.Is(err, framing.ErrFrameTooLarge) && retry < maxStaleRetries {
				logger.Debugf("handshake peer=%s: stale stream retry %d: %v", peer.peerID, retry+1, err)
				continue
			}
			logger.Warnf("handshake peer=%s failed: %v", peer.peerID, err)
			s.removePeer(peer, "handshake failed")
			return
		}
		if !peer.setHandshake(handshakeResult{sessionID: sessionID, deviceID: hello.DeviceID}) {
			_ = stream.Close()
			return
		}
		peer.signalReady()
		s.trackPeerOpen(sessionID, hello.DeviceID)
		logger.Infof("peer session %s opened (peer=%s device=%s)", sessionID, peer.peerID, hello.DeviceID)
		s.startPeerControlLoop(ctx, peer, stream)
		return
	}
}

func (s *Server) startPeerControlLoop(ctx context.Context, peer *peerSession, stream *mux.Stream) {
	controlCtx, stop := context.WithCancel(ctx)
	if !peer.setControl(stream, stop) {
		stop()
		_ = stream.Close()
		return
	}
	runner := tunnelcore.ControlRunner{
		Transport: s.ln, Config: s.liveness,
		LogFields: func() string { return "role=server peer=" + peer.peerID },
		OnDeath: func(err error) {
			if peerLeft(err) {
				s.endPeer(peer, "left", false)
				return
			}
			s.endPeer(peer, "liveness", true)
		},
		Progress: func() uint64 { return peer.dataConn().PayloadBytes() },
	}
	s.goTracked(func() {
		defer func() { _ = stream.Close() }()
		runner.Run(controlCtx, closedByCaller{stream})
	})
}

// a control stream whose Close is left to the loop that runs it. control.Run
// closes its stream the moment the read ends
type closedByCaller struct{ io.ReadWriter }

// leaves the stream open for the caller to close
func (closedByCaller) Close() error { return nil }

func (s *Server) servePeer(peer *peerSession) {
	if peer.sid() == "" && !s.establishPeerSession(peer) {
		return
	}
	session := peer.dataSession()
	if session == nil {
		return
	}
	for {
		if s.stopping() {
			return
		}
		stream, err := session.AcceptStream()
		if err != nil {
			if !s.stopping() {
				logger.Infof("server: AcceptStream(peer=%s) error - closing peer session: %v", peer.peerID, err)
				s.removePeer(peer, "closed")
			}
			return
		}
		go s.onStream(peer.group.Key(), tunnelcore.NewStream(stream))
	}
}

func (s *Server) streamContext() context.Context {
	if s.baseCtx != nil {
		return s.baseCtx
	}
	return context.Background()
}

func (s *Server) establishPeerSession(peer *peerSession) bool {
	if peer.sessionReady != nil {
		return s.waitPeerHandshake(peer)
	}
	session := peer.dataSession()
	if session == nil {
		return false
	}
	ctx := s.streamContext()
	stream, result, ok := s.answerHello(ctx, session, peer.group)
	if !ok {
		s.removePeer(peer, "handshake failed")
		return false
	}
	if !peer.setHandshake(result) {
		_ = stream.Close()
		s.trackPeerClose(result.sessionID, "closed")
		return false
	}
	s.startPeerControlLoop(ctx, peer, stream)
	return true
}

func (s *Server) waitPeerHandshake(peer *peerSession) bool {
	if peer.sessionReady == nil {
		return false
	}
	timer := time.NewTimer(peerHandshakeTimeout)
	defer timer.Stop()
	select {
	case <-peer.sessionReady:
		return peer.sid() != ""
	case <-timer.C:
		logger.Infof("server: peer %s did not handshake within %s - releasing session",
			peer.peerID, peerHandshakeTimeout)
		s.removePeer(peer, "handshake timeout")
		return false
	case <-s.done:
		s.removePeer(peer, "closed")
		return false
	}
}

// ends peer if it is still the session for its peer ID
func (s *Server) removePeer(peer *peerSession, reason string) {
	s.endPeer(peer, reason, true)
}

// removePeer, and with notify false it tells the peer nothing
func (s *Server) endPeer(peer *peerSession, reason string, notify bool) {
	if peer == nil {
		return
	}
	s.sessMu.Lock()
	if s.peerSessions[peer.peerID] != peer {
		s.sessMu.Unlock()
		return
	}
	delete(s.peerSessions, peer.peerID)
	if s.retiring == nil {
		s.retiring = make(map[string]*peerSession)
	}
	s.retiring[peer.peerID] = peer
	s.sessMu.Unlock()
	s.endPeerSession(peer, reason, notify)
	s.sessMu.Lock()
	own := s.retiring[peer.peerID] == peer
	if own {
		delete(s.retiring, peer.peerID)
	}
	s.sessMu.Unlock()
	if own {
		s.retirePeer(peer.peerID)
	}
}

// tells the transport that the session ended for peerID is over, when that
// session's teardown has not yet done so, before a new session for peerID is
// built
func (s *Server) retireEndedLocked(peerID string) {
	for s.retiring[peerID] != nil && s.peerSessions[peerID] == nil {
		delete(s.retiring, peerID)
		s.sessMu.Unlock()
		s.retirePeer(peerID)
		s.sessMu.Lock()
	}
}

// reports whether a control stream ended because the peer ended it: it closed
// the stream, or said it was leaving
func peerLeft(err error) bool {
	return errors.Is(err, io.EOF) || errors.Is(err, control.ErrClosedByPeer)
}

func (s *Server) closePeerSession(peer *peerSession, reason string) {
	s.endPeerSession(peer, reason, true)
}

// tears peer down, telling it first, with notify, that the session is over
func (s *Server) endPeerSession(peer *peerSession, reason string, notify bool) {
	peer.closeOnce.Do(func() {
		teardown := peer.closeSnapshot()
		peer.signalReady()
		if notify {
			notifyPeerClose(teardown.controlStrm)
		} else {
			teardown.closeConns()
		}
		if teardown.controlStop != nil {
			teardown.controlStop()
		}
		// the sessions close first: a closed session closes its streams
		if teardown.session != nil {
			_ = teardown.session.Close()
		}
		if teardown.controlSess != nil {
			_ = teardown.controlSess.Close()
		}
		if teardown.controlStrm != nil {
			_ = teardown.controlStrm.Close()
		}
		if teardown.controlConn != nil {
			_ = teardown.controlConn.Close()
		}
		if teardown.conn != nil {
			_ = teardown.conn.Close()
		}
		if teardown.sessionID != "" {
			s.trackPeerClose(teardown.sessionID, reason)
		}
	})
}

// bounds the close notice a peer is sent, as control's closeNoticeBudget bounds
// its own
const peerCloseNoticeBudget = 1500 * time.Millisecond

// tells the peer on stream that its session is over, waiting at most
// peerCloseNoticeBudget
func notifyPeerClose(stream *mux.Stream) {
	if stream == nil {
		return
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		tunnelcore.NotifyControlClose(stream)
	}()
	timer := time.NewTimer(peerCloseNoticeBudget)
	defer timer.Stop()
	select {
	case <-done:
	case <-timer.C:
	}
}

func (s *Server) trackPeerOpen(sessionID, deviceID string) {
	s.peersMu.Lock()
	s.peerStats[sessionID] = peerStat{deviceID: deviceID, openedAt: time.Now()}
	line := s.peersLineLocked()
	s.peersMu.Unlock()
	logger.Infof("peer connected: device=%s session=%s", deviceID, sessionID)
	logger.Infof("%s", line)
}

func (s *Server) trackPeerClose(sessionID, reason string) {
	s.peersMu.Lock()
	stat, ok := s.peerStats[sessionID]
	if !ok {
		s.peersMu.Unlock()
		return
	}
	delete(s.peerStats, sessionID)
	line := s.peersLineLocked()
	s.peersMu.Unlock()
	logger.Infof("peer disconnected: device=%s session=%s reason=%s duration=%s",
		stat.deviceID, sessionID, reason, time.Since(stat.openedAt).Round(time.Second))
	logger.Infof("%s", line)
}

func (s *Server) peersLineLocked() string {
	devices := make([]string, 0, len(s.peerStats))
	for _, stat := range s.peerStats {
		devices = append(devices, stat.deviceID)
	}
	sort.Strings(devices)
	return fmt.Sprintf("Current peers count: %d, Devices: [%s]", len(s.peerStats), strings.Join(devices, ", "))
}

func (s *Server) logPeersLine() {
	s.peersMu.Lock()
	line := s.peersLineLocked()
	s.peersMu.Unlock()
	logger.Infof("%s", line)
}

func (s *Server) stopping() bool {
	select {
	case <-s.done:
		return true
	default:
		return false
	}
}
