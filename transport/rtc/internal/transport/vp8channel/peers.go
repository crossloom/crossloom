package vp8channel

import (
	"fmt"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/crossloom/crossloom/transport/rtc/internal/logger"
)

const (
	// how long a per-peer session survives without traffic
	peerIdleTTL = 3 * time.Minute

	// how often idle peers are collected
	peerSweepInterval = 10 * time.Second

	// caps how many remote epochs one transport tracks at once
	maxPeers = 64

	// how long a peer whose server session has ended may stay silent before its
	// KCP state is released, instead of peerIdleTTL. A client still on the
	// epoch sends a keepalive at least every forceKeepalivePeriod
	retiredPeerIdle = 5 * forceKeepalivePeriod
)

// everything one remote epoch owns on the server side
type peerSession struct {
	epoch uint32
	data  *kcpRuntime
	out   chan *packetBuffer
	// stops the writer pump
	done      chan struct{}
	closeOnce sync.Once

	controlMu sync.Mutex
	control   *kcpRuntime
	closed    bool

	// a UnixNano timestamp refreshed by every inbound frame
	lastSeen int64

	// set when the server's session on this epoch has ended and cleared by the
	// next control-plane send
	retired atomic.Bool
}

// controlRuntime returns the peer's control KCP if one has been created
func newPeerSession(epoch uint32, data *kcpRuntime, out chan *packetBuffer) *peerSession {
	return &peerSession{epoch: epoch, data: data, out: out, done: make(chan struct{})}
}

func (s *peerSession) controlRuntime() *kcpRuntime {
	s.controlMu.Lock()
	defer s.controlMu.Unlock()

	return s.control
}

func (s *peerSession) touch(now time.Time) {
	// written under peerTable's lock, read under the same lock by sweep
	s.lastSeen = now.UnixNano()
}

// marks the epoch as owned by a server session again
func (s *peerSession) claim() {
	if s.retired.Load() {
		s.retired.Store(false)
	}
}

// stamps local, the transport's new epoch, into every frame the session sends
// from now on
func (s *peerSession) readdress(token, local uint32) {
	s.data.setHeader(buildEpochHeaderTo(token, local, s.epoch))

	s.controlMu.Lock()
	defer s.controlMu.Unlock()

	if s.control != nil {
		s.control.setHeader(buildEpochHeaderTo(token, local|controlEpochFlag, s.epoch|controlEpochFlag))
	}
}

// releases both KCP sessions and stops the writer pump
func (s *peerSession) close() {
	s.closeOnce.Do(func() {
		s.controlMu.Lock()
		s.closed = true
		control := s.control
		s.control = nil
		s.controlMu.Unlock()

		s.data.abortPeer()
		if control != nil {
			control.abortPeer()
		}

		close(s.done)
	})
}

type peerTable struct {
	mu       sync.RWMutex
	sessions map[uint32]*peerSession
	closed   bool

	// serializes the get-or-create path in peerSessionFor
	createMu sync.Mutex
}

// returns the session for epoch, refreshing its idle timer
func (t *peerTable) get(epoch uint32) *peerSession {
	t.mu.Lock()
	defer t.mu.Unlock()

	sess := t.sessions[epoch]
	if sess != nil {
		sess.touch(time.Now())
	}

	return sess
}

// returns the session for epoch without refreshing its idle timer
func (t *peerTable) lookup(epoch uint32) *peerSession {
	t.mu.RLock()
	defer t.mu.RUnlock()

	return t.sessions[epoch]
}

// installs a freshly created session, evicting the oldest peer when the table
// is full
func (t *peerTable) add(sess *peerSession) bool {
	t.mu.Lock()
	defer t.mu.Unlock()

	if t.closed {
		return false
	}

	if _, exists := t.sessions[sess.epoch]; exists {
		return false
	}

	if len(t.sessions) >= maxPeers {
		t.evictOldestLocked()
	}

	if t.sessions == nil {
		t.sessions = make(map[uint32]*peerSession)
	}

	sess.touch(time.Now())
	t.sessions[sess.epoch] = sess

	return true
}

func (t *peerTable) evictOldestLocked() {
	var (
		oldest *peerSession
		found  bool
	)

	for _, sess := range t.sessions {
		if !found || sess.lastSeen < oldest.lastSeen {
			oldest, found = sess, true
		}
	}

	if !found {
		return
	}

	logger.Infof("vp8channel: peer table full, evicting epoch=0x%08x", oldest.epoch)
	delete(t.sessions, oldest.epoch)
	oldest.close()
}

// evicts every session idle for longer than ttl, and every retired one idle for
// longer than retiredTTL
func (t *peerTable) sweep(ttl, retiredTTL time.Duration) {
	now := time.Now()
	cutoff := now.Add(-ttl).UnixNano()
	retiredCutoff := now.Add(-retiredTTL).UnixNano()

	t.mu.Lock()

	var stale []*peerSession

	for epoch, sess := range t.sessions {
		if sess.lastSeen < cutoff || (sess.retired.Load() && sess.lastSeen < retiredCutoff) {
			stale = append(stale, sess)
			delete(t.sessions, epoch)
		}
	}

	t.mu.Unlock()

	for _, sess := range stale {
		logger.Infof("vp8channel: peer session idle, releasing epoch=0x%08x", sess.epoch)
		sess.close()
	}
}

// detaches sess and closes it if it is still the table's session for its epoch
// and has been silent for longer than idle
func (t *peerTable) releaseIdle(sess *peerSession, idle time.Duration) bool {
	cutoff := time.Now().Add(-idle).UnixNano()

	t.mu.Lock()
	if t.sessions[sess.epoch] != sess || sess.lastSeen >= cutoff {
		t.mu.Unlock()
		return false
	}
	delete(t.sessions, sess.epoch)
	t.mu.Unlock()

	sess.close()

	return true
}

// releases every session and marks the table closed so no further peers are
// admitted
func (t *peerTable) closeAll() {
	t.mu.Lock()
	sessions := t.sessions
	t.sessions = nil
	t.closed = true
	t.mu.Unlock()

	for _, sess := range sessions {
		sess.close()
	}
}

func (t *peerTable) snapshot() []*peerSession {
	t.mu.RLock()
	defer t.mu.RUnlock()

	sessions := make([]*peerSession, 0, len(t.sessions))
	for _, sess := range t.sessions {
		sessions = append(sessions, sess)
	}

	return sessions
}

func (t *peerTable) len() int {
	t.mu.RLock()
	defer t.mu.RUnlock()

	return len(t.sessions)
}

func formatPeerID(epoch uint32) string {
	return fmt.Sprintf("%08x", epoch)
}

func parsePeerID(peerID string) (uint32, error) {
	v, err := strconv.ParseUint(peerID, 16, 32)
	if err != nil {
		return 0, fmt.Errorf("parse peer id %q: %w", peerID, err)
	}

	return uint32(v), nil
}

// returns the session for epoch, creating it on demand
func (p *streamTransport) peerSessionFor(epoch uint32) *peerSession {
	if sess := p.peers.get(epoch); sess != nil {
		return sess
	}

	p.peers.createMu.Lock()
	defer p.peers.createMu.Unlock()

	if sess := p.peers.get(epoch); sess != nil {
		return sess
	}

	peerID := formatPeerID(epoch)
	out := make(chan *packetBuffer, outboundQueueSize)
	acks := make(chan *packetBuffer, ackQueueSize)

	// address downlink frames to the specific client epoch so other clients do
	// not ingest them
	hdr := buildEpochHeaderTo(p.bindingToken, p.localEpochValue(), epoch)

	data, err := startKCPAcks(out, acks, func(payload []byte) {
		if p.onPeerData != nil {
			p.onPeerData(peerID, payload)
		}
	}, hdr, p.sendWindow)
	if err != nil {
		logger.Warnf("vp8channel: startKCP for peer 0x%08x failed: %v", epoch, err)

		return nil
	}

	sess := newPeerSession(epoch, data, out)

	if !p.peers.add(sess) {
		sess.close()

		return nil
	}

	logger.Infof("vp8channel: peer session created epoch=0x%08x peers=%d", epoch, p.peers.len())

	// pump outbound frames from this peer's queue into the writer
	go p.peerWriterPump(dataLane{
		out:    out,
		acks:   acks,
		conn:   func() *kcpConn { return data.conn },
		window: func(segments int) { data.sess.SetWindows(segments, 0) },
		trip:   data.trip,
		name:   "peer " + peerID,
		line:   lineWindow{relay: p.videoHold},
	}, sess.done)

	return sess
}

// returns the isolated control-plane KCP for a peer, creating it on demand
func (p *streamTransport) peerControlFor(epoch uint32) *kcpRuntime {
	sess := p.peerSessionFor(epoch)
	if sess == nil {
		return nil
	}

	return p.controlOf(sess)
}

// returns sess's control KCP, creating it on first use
func (p *streamTransport) controlOf(sess *peerSession) *kcpRuntime {
	epoch := sess.epoch

	sess.controlMu.Lock()
	defer sess.controlMu.Unlock()

	if sess.closed {
		return nil
	}

	if sess.control != nil {
		return sess.control
	}

	peerID := formatPeerID(epoch)

	// src = our control epoch; dst = the peer's control epoch so its loopback
	// filter accepts the frame and other clients drop it
	hdr := buildEpochHeaderTo(
		p.bindingToken,
		p.localEpochValue()|controlEpochFlag,
		epoch|controlEpochFlag,
	)

	control, err := startKCP(p.control.out, func(data []byte) {
		p.deliverPeerControlData(peerID, data)
	}, hdr, p.sendWindow)
	if err != nil {
		logger.Warnf("vp8channel: startKCP for peer control 0x%08x failed: %v", epoch, err)

		return nil
	}

	sess.control = control
	logger.Infof("vp8channel: per-peer control KCP created peerID=%s", peerID)

	return control
}

// carries the epoch restartPlanes has just rotated into every per-peer session
func (p *streamTransport) readdressPeers() {
	p.peers.createMu.Lock()
	defer p.peers.createMu.Unlock()

	local := p.localEpochValue()
	for _, sess := range p.peers.snapshot() {
		sess.readdress(p.bindingToken, local)
	}
}

// evicts idle peer sessions until the transport closes
func (p *streamTransport) sweepPeers() {
	ticker := time.NewTicker(peerSweepInterval)
	defer ticker.Stop()

	for {
		select {
		case <-p.closeCh:
			return
		case <-ticker.C:
			p.peers.sweep(peerIdleTTL, retiredPeerIdle)
		}
	}
}
