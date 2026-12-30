package bitrix24

import (
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pion/webrtc/v4"

	authbx "github.com/crossloom/crossloom/transport/rtc/internal/auth/bitrix24"
	"github.com/crossloom/crossloom/transport/rtc/internal/engine/lkdata"
	"github.com/crossloom/crossloom/transport/rtc/internal/logger"
)

// what an attempt needs before it can carry bytes
const (
	haveSubscriber uint8 = 1 << iota
	havePublisher
	haveReliable
	haveLossy
	haveAll = haveSubscriber | havePublisher | haveReliable | haveLossy

	// bounds the candidates held for a description that has not come
	maxQueuedCandidates = 64
)

// one attempt at the media room: its socket, its two peer connections and its
// data plane
type call struct {
	n        uint64
	mediaURL string
	api      *webrtc.API
	plane    *lkdata.Plane

	ready, failed chan struct{}

	subUp, pubUp atomic.Bool
	pairLogged   atomic.Bool

	// the reader goroutine alone touches these: whether a join was taken, its
	// ICE servers
	hasJoin bool
	servers []webrtc.ICEServer
	waiting map[string][]webrtc.ICECandidateInit
	queued  int

	// closes one peer connection; gone is closed once both are, or the wait for
	// them is given up
	closePeer func(*webrtc.PeerConnection) error
	gone      chan struct{}

	// owns hidden, what no line of this attempt's pion may say
	hiddenMu sync.RWMutex
	hidden   []string

	mu       sync.Mutex
	sig      *signal
	pub, sub *webrtc.PeerConnection
	have     uint8
	err      error
	torn     bool
	// set once the join is over and an end of the call asks for a rejoin
	live bool

	once sync.Once
}

func newCall(n uint64, mediaURL string, plane *lkdata.Plane) *call {
	return &call{
		n: n, mediaURL: mediaURL, plane: plane,
		ready: make(chan struct{}), failed: make(chan struct{}),
		waiting:   make(map[string][]webrtc.ICECandidateInit),
		closePeer: (*webrtc.PeerConnection).Close, gone: make(chan struct{}),
	}
}

// adds values no line of this attempt's pion may say
func (c *call) hide(values ...string) {
	c.hiddenMu.Lock()
	defer c.hiddenMu.Unlock()
	c.hidden = append(c.hidden, values...)
}

func (c *call) hideServers(servers []webrtc.ICEServer) {
	for _, srv := range servers {
		if credential, ok := srv.Credential.(string); ok {
			c.hide(credential)
		}
		for _, u := range srv.URLs {
			c.hide(iceHost(u))
		}
	}
}

// what every line of this attempt's pion goes through
func (c *call) mask(line string) string {
	c.hiddenMu.RLock()
	defer c.hiddenMu.RUnlock()
	return authbx.MaskText(line, c.hidden...)
}

func (c *call) done() <-chan struct{} { return c.plane.Signal() }

func (c *call) mark(step uint8) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.have == haveAll {
		return
	}
	if c.have |= step; c.have == haveAll {
		close(c.ready)
	}
}

// records why the attempt is over, the first reason only, which ends a join
// still waited on
func (c *call) fail(err error) (bool, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.err != nil {
		return false, c.live
	}
	c.err = err
	close(c.failed)
	return true, c.live
}

func (c *call) failure() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.err
}

// ends the join: the attempt is the session's until it fails
func (c *call) goLive() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.err != nil {
		return c.err
	}
	c.live = true
	return nil
}

func (c *call) joined() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.live
}

func (c *call) healthy() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.live && c.err == nil
}

// hands the attempt its socket; a torn down attempt closes it
func (c *call) setSignal(sig *signal) bool {
	c.mu.Lock()
	torn := c.torn
	if !torn {
		c.sig = sig
	}
	c.mu.Unlock()
	if torn {
		sig.close()
	}
	return !torn
}

// hands the attempt one peer connection; a torn down attempt closes it
func (c *call) keep(target string, pc *webrtc.PeerConnection) bool {
	c.mu.Lock()
	torn := c.torn
	switch {
	case torn:
	case target == targetPublisher:
		c.pub = pc
	default:
		c.sub = pc
	}
	c.mu.Unlock()
	if torn {
		_ = pc.Close()
	}
	return !torn
}

func (c *call) peerConnection(target string) *webrtc.PeerConnection {
	c.mu.Lock()
	defer c.mu.Unlock()
	if target == targetPublisher {
		return c.pub
	}
	return c.sub
}

func (c *call) send(frame []byte) error {
	c.mu.Lock()
	sig := c.sig
	c.mu.Unlock()
	if sig == nil {
		return ErrSessionClosed
	}
	return sig.send(frame)
}

// ends the attempt: the plane and the socket, with a normal close frame, at
// once
func (c *call) teardown() <-chan struct{} {
	c.once.Do(func() {
		c.mu.Lock()
		c.torn = true
		sig, pcs := c.sig, []*webrtc.PeerConnection{c.pub, c.sub}
		c.mu.Unlock()
		c.plane.End()
		if sig != nil {
			sig.close()
		}
		done := make(chan struct{})
		go func() {
			defer close(done)
			for _, pc := range pcs {
				if pc != nil {
					_ = c.closePeer(pc)
				}
			}
		}()
		go func() {
			defer close(c.gone)
			select {
			case <-done:
			case <-time.After(pcCloseTimeout):
				logger.Warnf("bitrix24: peer connection close timed out after %s", pcCloseTimeout)
			}
		}()
	})
	return c.gone
}

// handles one server frame, on the socket's reader goroutine
func (s *Session) onFrame(c *call, f serverFrame) {
	if c.plane.Done() {
		return
	}
	var err error
	switch f.Kind {
	case frameJoin:
		if !c.hasJoin { // a second one would leave a peer connection behind
			err = s.onJoin(c, f.Join)
		}
	case frameOffer:
		err = s.onOffer(c, *f.SDP)
	case frameAnswer:
		err = c.onAnswer(*f.SDP)
	case frameTrickle:
		c.addRemote(f.Trickle)
	case frameUpdate:
		c.plane.ApplyParticipants(f.Participants)
	case frameLeave:
		s.onLeave(c, f.Reason)
	case framePong, frameUnknown:
	}
	if err != nil {
		logger.Debugf("bitrix24: bad signal: %v", s.withhold(err))
		s.lost(c, lostSignalling, err)
	}
}

// takes the media server's join and offers the publisher
func (s *Session) onJoin(c *call, j *joinInfo) error {
	if j.SID == "" {
		return errNoSID
	}
	c.hasJoin = true
	c.servers = j.ICEServers
	c.hideServers(j.ICEServers) // before the first peer connection that logs them
	c.plane.SetLocal(j.SID)
	c.plane.ApplyParticipants(j.Others)
	s.noteSite(c.mediaURL)
	c.mu.Lock()
	sig := c.sig
	c.mu.Unlock()
	if sig != nil {
		go sig.ping(pingEvery(*j))
		go s.watchSilence(c, sig, j.PingTimeout)
	}
	return s.offerPublisher(c)
}

func (s *Session) newPeerConnection(c *call, target string) (*webrtc.PeerConnection, error) {
	pc, err := c.api.NewPeerConnection(iceConfig(c.servers))
	if err != nil {
		return nil, fmt.Errorf("bitrix24: new %s peer connection: %w", target, err)
	}
	pc.OnICECandidate(func(candidate *webrtc.ICECandidate) {
		if candidate == nil {
			return
		}
		if err := c.send(encodeTrickle(candidate.ToJSON(), target)); err != nil {
			logger.Debugf("bitrix24: a candidate was not sent")
		}
	})
	pc.OnConnectionStateChange(func(state webrtc.PeerConnectionState) { s.onState(c, pc, target, state) })
	pc.OnICEConnectionStateChange(func(state webrtc.ICEConnectionState) {
		// lost ignores the states of this end's own teardown
		if state == webrtc.ICEConnectionStateFailed {
			s.lost(c, lostICE, errICEFailed)
		}
		if state == webrtc.ICEConnectionStateClosed {
			s.lost(c, lostClosed, errICEClosed)
		}
	})
	if !c.keep(target, pc) {
		return nil, ErrSessionClosed
	}
	return pc, nil
}

func (s *Session) onState(c *call, pc *webrtc.PeerConnection, target string, state webrtc.PeerConnectionState) {
	logger.Debugf("bitrix24: %s peer connection %s", target, state)
	connected := state == webrtc.PeerConnectionStateConnected
	up := &c.subUp
	if target == targetPublisher {
		up = &c.pubUp
	}
	up.Store(connected)
	if connected {
		c.logPair(pc)
		if target == targetPublisher {
			c.mark(havePublisher)
		}
	}
}

// offers the peer connection this session sends on: the two data channels and
// no track
func (s *Session) offerPublisher(c *call) error {
	pc, err := s.newPeerConnection(c, targetPublisher)
	if err != nil {
		return err
	}
	ordered := true
	var noRetransmits uint16
	for _, channel := range []struct {
		label string
		init  webrtc.DataChannelInit
		step  uint8
	}{
		{lkdata.LabelReliable, webrtc.DataChannelInit{Ordered: &ordered}, haveReliable},
		{lkdata.LabelLossy, webrtc.DataChannelInit{Ordered: &ordered, MaxRetransmits: &noRetransmits}, haveLossy},
	} {
		dc, failed := pc.CreateDataChannel(channel.label, &channel.init)
		if failed != nil {
			return fmt.Errorf("bitrix24: create %s channel: %w", channel.label, failed)
		}
		s.Wire(c.plane, true, channel.step == haveReliable, dc)
		dc.OnOpen(func() { c.mark(channel.step) })
	}
	offer, err := pc.CreateOffer(nil)
	if err != nil {
		return fmt.Errorf("bitrix24: create offer: %w", err)
	}
	if err := pc.SetLocalDescription(offer); err != nil {
		return fmt.Errorf("bitrix24: publisher local description: %w", err)
	}
	return c.send(encodeOffer(offer.SDP))
}

// answers the server's offer on the subscriber peer connection
func (s *Session) onOffer(c *call, offer webrtc.SessionDescription) error {
	pc := c.peerConnection(targetSubscriber)
	if pc == nil {
		var err error
		if pc, err = s.newPeerConnection(c, targetSubscriber); err != nil {
			return err
		}
		pc.OnDataChannel(func(dc *webrtc.DataChannel) {
			switch dc.Label() {
			case lkdata.LabelReliable:
				s.Wire(c.plane, false, true, dc)
				// not the peer connection's word: the media server drops what
				// it is sent for a participant until this channel is open
				dc.OnOpen(func() { c.mark(haveSubscriber) })
			case lkdata.LabelLossy:
				s.Wire(c.plane, false, false, dc)
			}
		})
	}
	if err := pc.SetRemoteDescription(offer); err != nil {
		return fmt.Errorf("bitrix24: subscriber remote description: %w", err)
	}
	c.drain(targetSubscriber, pc)
	answer, err := pc.CreateAnswer(nil)
	if err != nil {
		return fmt.Errorf("bitrix24: create answer: %w", err)
	}
	if err := pc.SetLocalDescription(answer); err != nil {
		return fmt.Errorf("bitrix24: subscriber local description: %w", err)
	}
	return c.send(encodeAnswer(answer.SDP))
}

func (c *call) onAnswer(answer webrtc.SessionDescription) error {
	pc := c.peerConnection(targetPublisher)
	if pc == nil {
		return nil
	}
	if err := pc.SetRemoteDescription(answer); err != nil {
		return fmt.Errorf("bitrix24: publisher remote description: %w", err)
	}
	c.drain(targetPublisher, pc)
	return nil
}

// applies one remote candidate, or queues it until its peer connection has a
// remote description
func (c *call) addRemote(t *trickleInfo) {
	if t.Candidate == nil {
		return
	}
	pc := c.peerConnection(t.Target)
	if pc == nil || pc.RemoteDescription() == nil {
		if c.queued < maxQueuedCandidates {
			c.queued++
			c.waiting[t.Target] = append(c.waiting[t.Target], *t.Candidate)
		}
		return
	}
	addCandidate(pc, *t.Candidate)
}

func (c *call) drain(target string, pc *webrtc.PeerConnection) {
	c.queued -= len(c.waiting[target])
	for _, candidate := range c.waiting[target] {
		addCandidate(pc, candidate)
	}
	delete(c.waiting, target)
}

// adds one candidate; pion's error would quote it, so it is not logged
func addCandidate(pc *webrtc.PeerConnection, candidate webrtc.ICECandidateInit) {
	if err := pc.AddICECandidate(candidate); err != nil {
		logger.Debugf("bitrix24: a remote candidate was not added")
	}
}
