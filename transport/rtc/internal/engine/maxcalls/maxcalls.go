// package maxcalls is the engine for calls of the MAX messenger (VK): the
// tunnel rides the data channel of a two-party call
package maxcalls

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pion/webrtc/v4"

	"github.com/crossloom/crossloom/transport/rtc/internal/engine"
	"github.com/crossloom/crossloom/transport/rtc/internal/logger"
)

var (
	ErrSessionClosed     = errors.New("max: session closed")
	ErrNotConnected      = errors.New("max: no data channel is open")
	ErrNoEndpoint        = errors.New("max: no signaling endpoint")
	ErrNoUserID          = errors.New("max: the credentials name no user id")
	ErrTopology          = errors.New("max: the room is not of the DIRECT topology (create the call without a camera)")
	ErrNoConnectionFrame = errors.New("max: no connection frame from the SFU")
	ErrSeatRefused       = errors.New("max: the SFU refused the seat")
	ErrSeatTimeout       = errors.New("max: no answer to accept-call")
	ErrOfferTooLarge     = errors.New("max: the offer is over the relay's size cap")
)

const (
	topologyDirect = "DIRECT"
	channelLabel   = "datagram"
	// the largest SDP a relayed frame may carry
	relayCap = 3400
	// bounds the connection frame and the answer to accept-call
	seatWait = 15 * time.Second
	// and offerRetries pace the offers sent again while no answer has come
	offerRetryWait = 5 * time.Second
	offerRetries   = 6
	// how much the data channel may hold before a sender waits. pion's
	// DataChannel.Send never blocks
	sendHighWater = 1024 * 1024
	// bounds the candidates kept for a remote description that has not arrived
	pendingCandidates = 32
	maxReconnects     = 10
	limitReason       = "reconnect limit reached"
)

// the capability interfaces the transport layer type-asserts on
var _ engine.Session = (*Session)(nil)

type Session struct {
	engine.Reconnector

	cfg    engine.Config
	api    *webrtc.API
	onData func([]byte)

	mu       sync.Mutex
	endpoint string
	ice      []webrtc.ICEServer
	self     int64
	gen      *generation

	closed       atomic.Bool
	reconnecting atomic.Bool
	closeCh      chan struct{}
	closeOnce    sync.Once
	endOnce      sync.Once
}

// everything one join owns: the socket, the peer connection and what was
// negotiated on them
type generation struct {
	sig  *signaling
	pc   *webrtc.PeerConnection
	self int64
	dc   atomic.Pointer[webrtc.DataChannel]

	// the counterparty's uid once one is known
	peer     atomic.Int64
	peerConn atomic.Int64
	offered  atomic.Bool

	mu       sync.Mutex
	gathered []webrtc.ICECandidateInit // ours, for an offer sent again
	pending  []webrtc.ICECandidateInit // theirs, before the remote description

	windowMu sync.Mutex
	window   chan struct{}

	// closes on the answer to accept-call, with refusal set when the SFU said
	// no; done closes when the generation is torn down
	seated     chan struct{}
	seatedOnce sync.Once
	refusal    error
	done       chan struct{}
	doneOnce   sync.Once
}

func newGeneration(sig *signaling, pc *webrtc.PeerConnection, self int64) *generation {
	return &generation{
		sig: sig, pc: pc, self: self,
		window: make(chan struct{}), seated: make(chan struct{}), done: make(chan struct{}),
	}
}

// builds a session from the provider's credentials: URL is the join endpoint,
// Extra the TURN and STUN servers and our uid
func New(_ context.Context, cfg engine.Config) (engine.Session, error) {
	if cfg.URL == "" {
		return nil, ErrNoEndpoint
	}
	if uidOf(cfg.Extra) == 0 {
		return nil, ErrNoUserID
	}
	api, err := newAPI(cfg)
	if err != nil {
		return nil, err
	}
	s := &Session{cfg: cfg, api: api, onData: cfg.OnData, closeCh: make(chan struct{})}
	s.adopt(engine.Credentials{URL: cfg.URL, Token: cfg.Token, Extra: cfg.Extra})
	s.Configure(engine.ReconnectorConfig{
		MaxAttempts: maxReconnects,
		Reconnect:   s.reconnect,
		OnError:     func(err error) { logger.Debugf("max: reconnect failed: %v", err) },
		OnLimit:     func(string) { s.signalEnded(limitReason) },
		LimitReason: limitReason,
	})
	return s, nil
}

// makes creds the ones the next join uses
func (s *Session) adopt(creds engine.Credentials) {
	s.mu.Lock()
	s.endpoint = creds.URL
	s.ice = iceServersOf(creds.Extra)
	s.self = uidOf(creds.Extra)
	s.mu.Unlock()
}

func newAPI(cfg engine.Config) (*webrtc.API, error) {
	media := &webrtc.MediaEngine{}
	if err := media.RegisterCodec(webrtc.RTPCodecParameters{
		RTPCodecCapability: webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypeVP8, ClockRate: 90000},
		PayloadType:        96,
	}, webrtc.RTPCodecTypeVideo); err != nil {
		return nil, fmt.Errorf("max: video codec: %w", err)
	}
	if err := media.RegisterCodec(webrtc.RTPCodecParameters{
		RTPCodecCapability: webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypeOpus, ClockRate: 48000, Channels: 2},
		PayloadType:        111,
	}, webrtc.RTPCodecTypeAudio); err != nil {
		return nil, fmt.Errorf("max: audio codec: %w", err)
	}
	settings := webrtc.SettingEngine{}
	apply, err := engine.NewPionSettings(cfg.Pion().Options(engine.PionSettingsOptions{
		Resolver: cfg.Resolver, LoggerFactory: logger.NewPionLoggerFactory(),
		IPv4Only: true, DisableMulticast: true,
	}))
	if err != nil {
		return nil, err
	}
	if apply != nil {
		apply(&settings)
	}
	settings.SetNetworkTypes([]webrtc.NetworkType{webrtc.NetworkTypeUDP4, webrtc.NetworkTypeTCP4})
	return webrtc.NewAPI(webrtc.WithMediaEngine(media), webrtc.WithSettingEngine(settings)), nil
}

// joins the call: the signaling socket, the SFU's connection frame, the seat
func (s *Session) Connect(ctx context.Context) error {
	if s.closed.Load() {
		return ErrSessionClosed
	}
	s.mu.Lock()
	endpoint, ice, self := s.endpoint, s.ice, s.self
	s.mu.Unlock()

	sig, err := dialSignaling(ctx, endpoint, s.cfg.Resolver)
	if err != nil {
		return err
	}
	welcome, err := sig.awaitConnection(seatWait)
	if err != nil {
		sig.close()
		return err
	}
	if welcome.Conversation.Topology != topologyDirect {
		sig.close()
		return fmt.Errorf("%w: %s", ErrTopology, welcome.Conversation.Topology)
	}
	if len(ice) == 0 {
		ice = iceServersOfParams(welcome.Params)
	}
	pc, err := s.api.NewPeerConnection(webrtc.Configuration{ICEServers: ice})
	if err != nil {
		sig.close()
		return fmt.Errorf("max: peer connection: %w", err)
	}
	gen := newGeneration(sig, pc, self)
	s.wire(gen)
	logger.Infof("max: joined %s as peer %d", shortID(welcome.Conversation.ID), welcome.PeerID.ID)

	if _, err := sig.acceptCall(); err != nil {
		gen.teardown()
		return err
	}
	go s.readLoop(gen)
	if err := gen.awaitSeat(ctx, seatWait); err != nil {
		gen.teardown()
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed.Load() {
		gen.teardown()
		return ErrSessionClosed
	}
	s.gen = gen
	return nil
}

func (g *generation) awaitSeat(ctx context.Context, wait time.Duration) error {
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-g.seated:
		return g.refusal
	case <-g.done:
		return ErrSessionClosed
	case <-ctx.Done():
		return fmt.Errorf("max: seat: %w", ctx.Err())
	case <-timer.C:
		return ErrSeatTimeout
	}
}

func (g *generation) seat(refusal error) {
	g.seatedOnce.Do(func() {
		g.refusal = refusal
		close(g.seated)
	})
}

func (s *Session) wire(gen *generation) {
	gen.pc.OnDataChannel(func(dc *webrtc.DataChannel) {
		if dc.Label() == channelLabel {
			s.adoptChannel(gen, dc)
		}
	})
	gen.pc.OnTrack(func(track *webrtc.TrackRemote, _ *webrtc.RTPReceiver) {
		go drain(track)
	})
	gen.pc.OnICECandidate(func(c *webrtc.ICECandidate) {
		if c == nil {
			return
		}
		init := c.ToJSON()
		gen.mu.Lock()
		gen.gathered = append(gen.gathered, init)
		gen.mu.Unlock()
		if to := gen.peer.Load(); to != 0 {
			if err := gen.sig.relayCandidate(to, init); err != nil {
				logger.Debugf("max: candidate relay: %v", err)
			}
		}
	})
	gen.pc.OnConnectionStateChange(func(state webrtc.PeerConnectionState) {
		logger.Debugf("max: peer connection %s", state)
		switch state {
		case webrtc.PeerConnectionStateFailed:
			// a pair that lost its path, or never found one: a fresh join
			// negotiates again
			s.reconnectAttempt(gen)
		case webrtc.PeerConnectionStateNew, webrtc.PeerConnectionStateConnecting,
			webrtc.PeerConnectionStateConnected, webrtc.PeerConnectionStateDisconnected,
			webrtc.PeerConnectionStateClosed, webrtc.PeerConnectionStateUnknown:
		}
	})
}

// makes dc the generation's data channel: the tunnel's bytes in, the send
// window out
func (s *Session) adoptChannel(gen *generation, dc *webrtc.DataChannel) {
	dc.SetBufferedAmountLowThreshold(sendHighWater)
	dc.OnBufferedAmountLow(gen.openSendWindow)
	dc.OnMessage(func(m webrtc.DataChannelMessage) {
		if s.onData != nil {
			s.onData(m.Data)
		}
	})
	dc.OnOpen(func() { logger.Infof("max: data channel open") })
	dc.OnClose(func() { logger.Debugf("max: data channel closed") })
	gen.dc.Store(dc)
}

// reads a track nothing consumes, so its packets do not pile up
func drain(track *webrtc.TrackRemote) {
	buf := make([]byte, 1500)
	for {
		if _, _, err := track.Read(buf); err != nil {
			return
		}
	}
}

func (s *Session) readLoop(gen *generation) {
	for {
		f, err := gen.sig.read()
		if err != nil {
			if !gen.isDone() && !s.closed.Load() {
				logger.Debugf("%v", err)
				s.reconnectAttempt(gen)
			}
			return
		}
		s.handle(gen, f)
	}
}

func (s *Session) handle(gen *generation, f *frame) {
	switch {
	case f.ping:
		if err := gen.sig.pong(); err != nil {
			logger.Debugf("%v", err)
		}
	case f.Type == frameResponse && f.Response == cmdAcceptCall:
		gen.seat(nil)
		// the list names who is in the room already; its sockets are up, so the
		// lower uid may offer at once
		for _, uid := range f.ParticipantIDs {
			if uid != gen.self {
				s.peerSeen(gen, uid, 0)
				break
			}
		}
	case f.Type == frameError:
		logger.Debugf("max: the SFU answered an error: %s (%s)", f.Error, f.Message)
		gen.seat(fmt.Errorf("%w: %s", ErrSeatRefused, f.Error))
	case f.Type == frameNotification && f.Notification == noteRegisteredPeer:
		if f.ParticipantID != 0 && f.ParticipantID != gen.self {
			s.peerSeen(gen, f.ParticipantID, f.PeerID.ID)
		}
	case f.Type == frameNotification && f.Notification == noteTransmittedData:
		s.handleRelay(gen, f)
	}
}

// a sign that the counterparty's socket is up: the room list at our seat, or
// its registration push
func (s *Session) peerSeen(gen *generation, uid, conn int64) {
	if known := gen.peer.Load(); known != 0 && known != uid {
		logger.Debugf("max: participant %d seen beside the pair, ignored", uid)
		return
	}
	gen.peer.Store(uid)
	if negotiated := gen.peerConn.Load(); negotiated != 0 {
		if conn != 0 && conn != negotiated {
			logger.Infof("max: peer %d joined again; rejoining", uid)
			s.reconnectAttempt(gen)
		}
		return
	}
	if gen.self > uid {
		return // the lower uid offers; we answer
	}
	s.offer(gen, uid)
}

func (s *Session) offer(gen *generation, to int64) {
	if gen.offered.CompareAndSwap(false, true) {
		// the measured shape: two recvonly video transceivers and a recvonly
		// audio one beside the data channel
		for _, kind := range []webrtc.RTPCodecType{
			webrtc.RTPCodecTypeVideo, webrtc.RTPCodecTypeVideo, webrtc.RTPCodecTypeAudio,
		} {
			if _, err := gen.pc.AddTransceiverFromKind(kind,
				webrtc.RTPTransceiverInit{Direction: webrtc.RTPTransceiverDirectionRecvonly}); err != nil {
				logger.Warnf("max: %s transceiver: %v", kind, err)
				return
			}
		}
		dc, err := gen.pc.CreateDataChannel(channelLabel, nil)
		if err != nil {
			logger.Warnf("max: data channel: %v", err)
			return
		}
		s.adoptChannel(gen, dc)
		offer, err := gen.pc.CreateOffer(nil)
		if err != nil {
			logger.Warnf("max: offer: %v", err)
			return
		}
		if err := gen.pc.SetLocalDescription(offer); err != nil {
			logger.Warnf("max: local offer: %v", err)
			return
		}
		go s.offerAgain(gen, to)
	}
	if err := s.relayLocal(gen, to); err != nil {
		logger.Warnf("max: offer to %d: %v", to, err)
	}
}

// sends the offer again while no answer has come, a bounded number of times
func (s *Session) offerAgain(gen *generation, to int64) {
	timer := time.NewTimer(offerRetryWait)
	defer timer.Stop()
	for range offerRetries {
		select {
		case <-gen.done:
			return
		case <-timer.C:
		}
		if gen.peerConn.Load() != 0 {
			return
		}
		logger.Debugf("max: no answer from %d in %s, offering again", to, offerRetryWait)
		if err := s.relayLocal(gen, to); err != nil {
			logger.Debugf("max: offer to %d: %v", to, err)
		}
		timer.Reset(offerRetryWait)
	}
}

// sends the current local description, candidates stripped, and then every
// candidate gathered so far, one a frame
func (s *Session) relayLocal(gen *generation, to int64) error {
	desc := gen.pc.LocalDescription()
	if desc == nil {
		return ErrNotConnected
	}
	sdp := stripCandidates(desc.SDP)
	if len(sdp) > relayCap {
		return fmt.Errorf("%w: %d bytes", ErrOfferTooLarge, len(sdp))
	}
	if err := gen.sig.relaySDP(to, webrtc.SessionDescription{Type: desc.Type, SDP: sdp}); err != nil {
		return err
	}
	logger.Infof("max: %s relayed to %d (%d bytes SDP)", desc.Type, to, len(sdp))
	gen.mu.Lock()
	gathered := append([]webrtc.ICECandidateInit(nil), gen.gathered...)
	gen.mu.Unlock()
	for _, c := range gathered {
		if err := gen.sig.relayCandidate(to, c); err != nil {
			return err
		}
	}
	return nil
}

// acts on a frame the counterparty sent through the relay: its offer, its
// answer or one candidate
func (s *Session) handleRelay(gen *generation, f *frame) {
	var p relayPayload
	if err := json.Unmarshal(f.Data, &p); err != nil {
		logger.Debugf("max: relayed frame: %v", err)
		return
	}
	from, conn := f.ParticipantID, f.PeerID.ID
	switch {
	case from == 0 || from == gen.self:
		logger.Debugf("max: a relayed frame that names no sender, dropped")
	case p.SDP != nil && p.SDP.Type == webrtc.SDPTypeOffer:
		s.answer(gen, from, conn, *p.SDP)
	case p.SDP != nil && p.SDP.Type == webrtc.SDPTypeAnswer:
		s.applyAnswer(gen, from, conn, *p.SDP)
	case p.Candidate != nil:
		gen.addRemoteCandidate(conn, *p.Candidate)
	}
}

func (s *Session) answer(gen *generation, from, conn int64, offer webrtc.SessionDescription) {
	if known := gen.peer.Load(); known != 0 && known != from {
		logger.Debugf("max: an offer from %d beside the pair, ignored", from)
		return
	}
	if negotiated := gen.peerConn.Load(); negotiated != 0 {
		if conn == negotiated {
			if err := s.relayLocal(gen, from); err != nil {
				logger.Debugf("max: answer to %d again: %v", from, err)
			}
			return
		}
		logger.Infof("max: peer %d offered from a new connection; rejoining", from)
		s.reconnectAttempt(gen)
		return
	}
	if gen.offered.Load() {
		logger.Warnf("max: an offer from %d while ours is out: both sides offered", from)
		return
	}
	gen.peer.Store(from)
	if err := gen.pc.SetRemoteDescription(offer); err != nil {
		logger.Warnf("max: remote offer: %v", err)
		return
	}
	answer, err := gen.pc.CreateAnswer(nil)
	if err != nil {
		logger.Warnf("max: answer: %v", err)
		return
	}
	if err := gen.pc.SetLocalDescription(answer); err != nil {
		logger.Warnf("max: local answer: %v", err)
		return
	}
	gen.peerConn.Store(conn)
	if err := s.relayLocal(gen, from); err != nil {
		logger.Warnf("max: answer to %d: %v", from, err)
		return
	}
	gen.applyPending()
}

// applies the counterparty's answer to our offer; a second one (to an offer
// sent again) changes nothing
func (s *Session) applyAnswer(gen *generation, from, conn int64, answer webrtc.SessionDescription) {
	if !gen.offered.Load() || from != gen.peer.Load() || gen.peerConn.Load() != 0 {
		logger.Debugf("max: an answer from %d that answers nothing, ignored", from)
		return
	}
	if err := gen.pc.SetRemoteDescription(answer); err != nil {
		logger.Warnf("max: remote answer: %v", err)
		return
	}
	gen.peerConn.Store(conn)
	logger.Infof("max: answer of %d applied (%d bytes SDP)", from, len(answer.SDP))
	gen.applyPending()
}

// adds one of the counterparty's candidates, or keeps it for the remote
// description still to come
func (g *generation) addRemoteCandidate(conn int64, c webrtc.ICECandidateInit) {
	if negotiated := g.peerConn.Load(); negotiated != 0 && conn != 0 && conn != negotiated {
		return
	}
	if g.pc.RemoteDescription() == nil {
		g.mu.Lock()
		if len(g.pending) < pendingCandidates {
			g.pending = append(g.pending, c)
		}
		g.mu.Unlock()
		return
	}
	if err := g.pc.AddICECandidate(c); err != nil {
		logger.Debugf("max: remote candidate: %v", err)
	}
}

// adds the candidates that came before the remote description
func (g *generation) applyPending() {
	g.mu.Lock()
	pending := g.pending
	g.pending = nil
	g.mu.Unlock()
	for _, c := range pending {
		if err := g.pc.AddICECandidate(c); err != nil {
			logger.Debugf("max: remote candidate: %v", err)
		}
	}
}

// writes to the data channel, waiting at the high-water mark for the channel to
// drain
func (s *Session) Send(data []byte) error {
	gen := s.current()
	if gen == nil {
		return ErrNotConnected
	}
	dc := gen.dc.Load()
	if dc == nil || dc.ReadyState() != webrtc.DataChannelStateOpen {
		return ErrNotConnected
	}
	if err := gen.awaitSendWindow(dc, s.closeCh); err != nil {
		return err
	}
	if err := dc.Send(data); err != nil {
		return fmt.Errorf("max: data channel send: %w", err)
	}
	return nil
}

// waits until the channel holds no more than the high-water mark
func (g *generation) awaitSendWindow(dc *webrtc.DataChannel, closeCh <-chan struct{}) error {
	for {
		window := g.sendWindow()
		if dc.BufferedAmount() <= sendHighWater {
			return nil
		}
		select {
		case <-window:
		case <-g.done:
			return ErrNotConnected
		case <-closeCh:
			return ErrSessionClosed
		}
	}
}

func (g *generation) sendWindow() <-chan struct{} {
	g.windowMu.Lock()
	defer g.windowMu.Unlock()
	return g.window
}

// releases every waiting sender and arms the next wait. pion calls it once per
// crossing of the threshold
func (g *generation) openSendWindow() {
	g.windowMu.Lock()
	defer g.windowMu.Unlock()
	close(g.window)
	g.window = make(chan struct{})
}

func (g *generation) isDone() bool {
	select {
	case <-g.done:
		return true
	default:
		return false
	}
}

// ends the generation: the socket, so the read loop returns, and the peer
// connection
func (g *generation) teardown() {
	g.doneOnce.Do(func() { close(g.done) })
	g.sig.close()
	_ = g.pc.Close()
}

func (s *Session) current() *generation {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.gen
}

func (s *Session) CanSend() bool {
	gen := s.current()
	if gen == nil || gen.isDone() {
		return false
	}
	dc := gen.dc.Load()
	return dc != nil && dc.ReadyState() == webrtc.DataChannelStateOpen
}

// mirrors CanSend: one peer connection carries both ways
func (s *Session) SubscriberCanSend() bool { return s.CanSend() }

func (s *Session) GetBufferedAmount() uint64 {
	gen := s.current()
	if gen == nil {
		return 0
	}
	if dc := gen.dc.Load(); dc != nil {
		return dc.BufferedAmount()
	}
	return 0
}

// asks the supervisor for a rejoin on behalf of one generation; one already
// torn down
func (s *Session) reconnectAttempt(gen *generation) {
	if s.closed.Load() || gen.isDone() {
		return
	}
	s.Request(s.closed.Load(), s.reconnecting.Load())
}

func (s *Session) Reconnect(reason string) {
	if s.closed.Load() {
		return
	}
	logger.Debugf("max: reconnect requested: %s", reason)
	s.Request(s.closed.Load(), s.reconnecting.Load())
}

// tears the current join down and joins again, with fresh credentials when the
// provider gives them (a new join of the same session key
func (s *Session) reconnect(ctx context.Context) error {
	if s.closed.Load() {
		return ErrSessionClosed
	}
	s.reconnecting.Store(true)
	defer s.reconnecting.Store(false)

	s.mu.Lock()
	gen := s.gen
	s.gen = nil
	s.mu.Unlock()
	if gen != nil {
		gen.teardown()
	}
	if s.cfg.Refresh != nil {
		creds, err := s.cfg.Refresh(ctx)
		if err != nil {
			return fmt.Errorf("refresh credentials: %w", err)
		}
		s.adopt(creds)
	}
	if err := s.Connect(ctx); err != nil {
		return err
	}
	s.NotifyReconnect()
	return nil
}

// services the session's reconnect requests until ctx ends or the session
// closes
func (s *Session) WatchConnection(ctx context.Context) {
	s.Watch(ctx, s.closeCh)
}

// ends the session for good: the verdict is reported once, and everything
// waiting on the session stops with it
func (s *Session) signalEnded(reason string) {
	s.endOnce.Do(func() { s.SignalEnded(reason) })
	s.closed.Store(true)
	s.closeOnce.Do(func() { close(s.closeCh) })
}

func (s *Session) Close() error {
	s.closed.Store(true)
	s.mu.Lock()
	gen := s.gen
	s.gen = nil
	s.mu.Unlock()
	if gen != nil {
		gen.teardown()
	}
	s.closeOnce.Do(func() { close(s.closeCh) })
	return nil
}

// reads the TURN and STUN servers the provider put in Extra
func iceServersOf(extra map[string]string) []webrtc.ICEServer {
	var servers []webrtc.ICEServer
	if urls := listOf(extra["turnUrl"]); len(urls) > 0 {
		servers = append(servers, webrtc.ICEServer{
			URLs: urls, Username: extra["turnUsername"], Credential: extra["turnCredential"],
		})
	}
	if urls := listOf(extra["stunUrl"]); len(urls) > 0 {
		servers = append(servers, webrtc.ICEServer{URLs: urls})
	}
	return servers
}

// reads the servers the SFU's connection frame names
func iceServersOfParams(params conversationParams) []webrtc.ICEServer {
	var servers []webrtc.ICEServer
	if len(params.TURN.URLs) > 0 {
		servers = append(servers, webrtc.ICEServer{
			URLs: params.TURN.URLs, Username: params.TURN.Username, Credential: params.TURN.Credential,
		})
	}
	if len(params.STUN.URLs) > 0 {
		servers = append(servers, webrtc.ICEServer{URLs: params.STUN.URLs})
	}
	return servers
}

func listOf(v string) []string {
	var out []string
	for _, item := range strings.Split(v, ",") {
		if item = strings.TrimSpace(item); item != "" {
			out = append(out, item)
		}
	}
	return out
}

// reads our uid from the credentials; 0 when they name none
func uidOf(extra map[string]string) int64 {
	uid, err := strconv.ParseInt(extra["userId"], 10, 64)
	if err != nil || uid <= 0 {
		return 0
	}
	return uid
}

// takes the candidate lines out of an SDP: they trickle one a frame, under the
// relay cap
func stripCandidates(sdp string) string {
	lines := strings.Split(sdp, "\r\n")
	kept := lines[:0]
	for _, line := range lines {
		if !strings.HasPrefix(line, "a=candidate:") {
			kept = append(kept, line)
		}
	}
	return strings.Join(kept, "\r\n")
}

func shortID(id string) string {
	if len(id) > 8 {
		return id[:8]
	}
	return id
}
