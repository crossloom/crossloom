package vkcalls

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pion/webrtc/v4"

	"github.com/crossloom/crossloom/transport/rtc/internal/engine"
	"github.com/crossloom/crossloom/transport/rtc/internal/logger"
)

// session errors
var (
	ErrSessionClosed   = errors.New("vkcalls: session closed")
	ErrNoEndpoint      = errors.New("vkcalls: signaling endpoint missing")
	ErrOfferTimeout    = errors.New("vkcalls: no producer offer arrived")
	ErrConnectTimeout  = errors.New("vkcalls: peer connection did not connect")
	ErrSendUnsupported = errors.New("vkcalls: send requires the video transport")
)

const (
	offerWait     = 30 * time.Second
	connectWait   = 30 * time.Second
	commandSeqMod = 1 << 20
	// bounds the supervisor's rejoin attempts before the session ends with the
	// limit reason
	maxReconnects = 10

	// the SDK's statisticsInterval: how often the client reports decoded frames
	// to the SFU
	perfStatInterval = 5 * time.Second
)

// how many cameras the SFU forwards to this consumer at a time
const consumerPlaces = 36

// the allocate-consumer feature report: only what this engine implements
func referenceCapabilities() map[string]any {
	return map[string]any{
		"estimatedPerformanceIndex": 0, "audioMix": true, "consumerUpdate": true,
		"producerNotificationDataChannelVersion": 8, "producerCommandDataChannelVersion": 3,
		"consumerScreenDataChannelVersion": 1, "producerScreenDataChannelVersion": 1,
		"asrDataChannelVersion": 1, "animojiDataChannelVersion": 2, "animojiBackendRender": true,
		"onDemandTracks": true, "unifiedPlan": true, "singleSession": true, "videoTracksCount": consumerPlaces,
		"red": true, "audioShare": true, "fastScreenShare": true, "videoSuspend": false,
		"simulcast": true, "simulcastNativeOrder": true, "consumerFastScreenShare": false,
		"consumerFastScreenShareQualityOnDemand": false, "transparentAudio": false,
	}
}

// an engine.Session over one VK Calls SERVER conversation
type Session struct {
	cfg      engine.Config
	endpoint string
	peerID   string
	iceJSON  string
	// the client this session speaks as (VK or VK_TEAMS)
	profile clientProfile

	video engine.VideoTrackState

	engine.Reconnector

	mu           sync.Mutex
	gen          *generation
	encodings    []webrtc.RTPEncodingParameters // EXPERIMENT: the publish encodings
	closed       atomic.Bool
	reconnecting atomic.Bool
	closeCh      chan struct{}
	closeOnce    sync.Once
	endOnce      sync.Once
	// hears a VK_TEAMS session's lost links (SetLinkLostHandler)
	lostHandler atomic.Pointer[func(string)]
}

// bundles everything one connection attempt owns, so closing it tears the whole
// attempt down (spec 7.3
type generation struct {
	signal  *signalingClient
	pc      *webrtc.PeerConnection
	command commandChannel
	notify  *webrtc.DataChannel
	shape   *ShapeState
	// what Pion's views of this connection's offers settled
	view *viewMemo

	registryMu sync.Mutex
	registry   Registry
	// the others in the conversation, whose cameras the layout asks for (by
	// string key until the registry names them)
	participants map[string]bool
	// the participants who hung up lately, and when: a camera named after its
	// participant left is not asked for
	left       map[string]time.Time
	commandSeq int
	// commandSeq at the last hang-up
	stoppedAt int
	// when the connection came up
	since time.Time
	// says once that the conversation has no place for a newcomer
	fullOnce sync.Once
	// keeps the layouts in the order of what they were built from
	layoutMu  sync.Mutex
	sessionID string
	connected chan struct{}
	done      chan struct{}
	doneOnce  sync.Once

	// judges this attempt's link (nil for the VK profile), lose is the
	// session's linkLost bound to it
	watch *stallWatch
	lose  func(reason string)
	lost  atomic.Bool
}

// isDone says whether this attempt was torn down: a failure it raised after
// that says nothing about the session

// builds a VK Calls session from provider credentials
func New(_ context.Context, cfg engine.Config) (engine.Session, error) {
	return newSession(vkProfile, cfg)
}

func NewTeams(_ context.Context, cfg engine.Config) (engine.Session, error) {
	return newSession(vkTeamsProfile, cfg)
}

func newSession(p clientProfile, cfg engine.Config) (engine.Session, error) {
	if cfg.URL == "" {
		return nil, ErrNoEndpoint
	}
	s := &Session{
		cfg: cfg, endpoint: cfg.URL,
		peerID: cfg.Extra["peer_id_hint"], iceJSON: cfg.Extra["ice_servers"],
		profile: p, closeCh: make(chan struct{}),
	}
	s.Configure(engine.ReconnectorConfig{
		MaxAttempts: maxReconnects,
		Reconnect:   s.reconnect,
		OnError:     func(err error) { logger.Debugf("vkcalls: reconnect failed: %v", err) },
		OnLimit:     func(string) { s.signalEnded("reconnect limit reached") },
		LimitReason: "reconnect limit reached",
	})
	return s, nil
}

// records a local track for the next connection
func (s *Session) AddVideoTrack(track webrtc.TrackLocal) error {
	s.video.StoreVideoTrack(track)
	return nil
}

func (s *Session) SetVideoTrackHandler(cb func(*webrtc.TrackRemote, *webrtc.RTPReceiver)) {
	s.video.SetVideoTrackHandler(cb)
}

// joins the conversation and brings the bundled peer connection to the
// connected state with an active media subscription
func (s *Session) Connect(ctx context.Context) error {
	if s.closed.Load() {
		return ErrSessionClosed
	}

	// a fresh join carries no peer id: the hint names this client only to a
	// retry join (tgt=retry), which the reconnect path issues
	signal, err := dialSignaling(ctx, s.endpoint, s.profile, s.cfg.Resolver)
	if err != nil {
		return err
	}
	connection, err := s.waitConnected(ctx, signal)
	if err != nil {
		signal.close()
		return err
	}
	if _, err := signal.command(ctx, "allocate-consumer",
		map[string]any{"capabilities": referenceCapabilities()}); err != nil {
		signal.close()
		return err
	}
	if _, err := signal.command(ctx, "update-media-modifiers", map[string]any{
		"mediaModifiers": map[string]any{"denoise": true, "denoiseAnn": true},
	}); err != nil {
		signal.close()
		return err
	}

	gen := s.newGeneration(signal)
	offerNote := waitOffer(ctx, signal)
	if offerNote.Description == "" {
		signal.close()
		return ErrOfferTimeout
	}
	gen.sessionID = offerNote.SessionID
	gen.watch.seed(offerNote.Description)
	if err := s.setMediaSettings(ctx, signal); err != nil {
		signal.close()
		return err
	}
	if err := s.negotiate(ctx, gen, offerNote.Description); err != nil {
		gen.teardown()
		return err
	}

	gen.up()
	s.mu.Lock()
	s.gen = gen
	s.mu.Unlock()
	go gen.perfStatLoop()
	go s.run(gen, connection)
	return nil
}

func (s *Session) newGeneration(signal *signalingClient) *generation {
	gen := &generation{
		signal:    signal,
		shape:     NewShapeState(),
		registry:  Registry{},
		connected: make(chan struct{}),
		done:      make(chan struct{}),
	}
	if s.profile.watchesStall {
		gen.watch = newStallWatch()
	}
	gen.lose = func(reason string) { s.linkLost(gen, reason) }
	return gen
}

// sends the change-media-settings command from the session's profile
func (s *Session) setMediaSettings(ctx context.Context, signal *signalingClient) error {
	_, err := signal.command(ctx, "change-media-settings",
		map[string]any{"mediaSettings": s.profile.mediaSettings})
	return err
}

// waits for the connection notification and, when the room opened outside
// SERVER topology, keeps waiting while recruiting the signaling-only guests
// that flip a fresh room
func (s *Session) waitConnected(ctx context.Context, signal *signalingClient) (notification, error) {
	connection, err := signal.awaitJoin(ctx)
	if err != nil {
		return notification{}, err
	}
	direct := connection.Conversation == nil || connection.Conversation.Topology != topologyServer
	if !direct {
		return connection, nil
	}
	flipDone := make(chan struct{})
	go s.recruitGuests(ctx, flipDone)
	defer close(flipDone)
	if err := signal.waitServerTopology(ctx, connection); err != nil {
		return notification{}, err
	}
	return connection, nil
}

// answers one producer offer: the bundled peer connection mirrors the offer's
// codecs, the shaped answer passes the transport gate and accept-producer
// completes the session
func (s *Session) negotiate(ctx context.Context, gen *generation, offer string) error {
	// Pion negotiates its own view of the offer, one meaning per payload type;
	// the SFU is answered from the real one
	gen.view = &viewMemo{}
	view, err := pionView(offer, s.publishCodecs(), gen.view)
	if err != nil {
		return err
	}
	api, err := newWebRTCAPI(view, s.cfg, s.cfg.Resolver)
	if err != nil {
		return err
	}
	pc, err := api.NewPeerConnection(webrtc.Configuration{ICEServers: iceServersOf(s.iceJSON)})
	if err != nil {
		return fmt.Errorf("vkcalls: new peer connection: %w", err)
	}
	gen.pc = pc

	// the remote description is set before tracks attach
	if err := pc.SetRemoteDescription(webrtc.SessionDescription{Type: webrtc.SDPTypeOffer, SDP: view}); err != nil {
		return fmt.Errorf("vkcalls: set remote description: %w", err)
	}
	// the publish slot carries the video transport's track
	if err := s.openControlChannels(gen, pc); err != nil {
		return err
	}
	senders := map[string]*webrtc.RTPSender{}
	s.video.RangeVideoTracks(func(track webrtc.TrackLocal, _ bool) {
		// EXPERIMENT: a track with a RID joins the sender of its track id as
		// one more simulcast encoding
		if base, ok := senders[track.ID()]; ok && track.RID() != "" {
			if err := base.AddEncoding(track); err != nil {
				logger.Debugf("vkcalls: add encoding %s: %v", track.RID(), err)
			}
			return
		}
		sender, err := pc.AddTrack(track)
		if err != nil {
			logger.Debugf("vkcalls: add track: %v", err)
			return
		}
		senders[track.ID()] = sender
		go drainRTCP(sender)
	})
	s.mu.Lock()
	s.encodings = nil
	s.mu.Unlock()
	for _, sender := range senders {
		for _, enc := range sender.GetParameters().Encodings {
			if enc.RID != "" {
				logger.Debugf("vkcalls: encoding rid=%s ssrc=%d", enc.RID, enc.SSRC)
			}
			s.mu.Lock()
			s.encodings = append(s.encodings, enc)
			s.mu.Unlock()
		}
	}
	pc.OnTrack(func(track *webrtc.TrackRemote, receiver *webrtc.RTPReceiver) {
		logger.Debugf("vkcalls: remote track kind=%s codec=%s ssrc=%d", track.Kind(), track.Codec().MimeType, track.SSRC())
		if handler := s.video.VideoTrackHandler(); handler != nil {
			handler(track, receiver)
		}
	})
	pc.OnConnectionStateChange(func(state webrtc.PeerConnectionState) {
		logger.Debugf("vkcalls: peer connection %s", state)
		switch state {
		case webrtc.PeerConnectionStateConnected:
			select {
			case <-gen.connected:
			default:
				close(gen.connected)
			}
		case webrtc.PeerConnectionStateFailed, webrtc.PeerConnectionStateClosed:
			s.linkLost(gen, reasonPeerFailed)
		case webrtc.PeerConnectionStateNew, webrtc.PeerConnectionStateConnecting,
			webrtc.PeerConnectionStateDisconnected, webrtc.PeerConnectionStateUnknown:
		}
	})

	return s.acceptOffer(ctx, gen, offer)
}

// lists the encoding names of the local video tracks' codecs ("vp8")
func (s *Session) publishCodecs() []string {
	var out []string
	s.video.RangeVideoTracks(func(track webrtc.TrackLocal, _ bool) {
		if coded, ok := track.(interface {
			Codec() webrtc.RTPCodecCapability
		}); ok {
			out = append(out, strings.ToLower(strings.TrimPrefix(coded.Codec().MimeType, "video/")))
		}
	})
	return out
}

// creates the two service data channels the engine speaks
func (s *Session) openControlChannels(gen *generation, pc *webrtc.PeerConnection) error {
	ordered := true
	notify, err := pc.CreateDataChannel("producerNotification", &webrtc.DataChannelInit{Ordered: &ordered})
	if err != nil {
		return fmt.Errorf("vkcalls: producer notification channel: %w", err)
	}
	gen.notify = notify
	command, err := pc.CreateDataChannel("producerCommand", &webrtc.DataChannelInit{Ordered: &ordered})
	if err != nil {
		return fmt.Errorf("vkcalls: producer command channel: %w", err)
	}
	gen.command = command
	// the participants known at connect, and a registry that arrived first, are
	// subscribed as soon as the channel can carry the layout
	command.OnOpen(func() {
		// the SDK configures its encodings right after accept-producer
		// (sync({force:true}))
		{
			gen.registryMu.Lock()
			gen.commandSeq++
			seq := gen.commandSeq
			gen.registryMu.Unlock()
			w, h, fps, kbps := layerProfile()
			frame := encodeChangeSimulcast(seq, "l", w, h, fps, kbps*1000)
			logger.Debugf("vkcalls: change-simulcast %x: %v", frame, command.Send(frame))
		}
		gen.subscribeAll()
	})
	command.OnMessage(func(message webrtc.DataChannelMessage) {
		s.onCommandReply(gen, message.Data)
	})

	notify.OnMessage(func(message webrtc.DataChannelMessage) {
		s.onServiceFrame(gen, message.Data)
	})
	return nil
}

// shapes the answer for the current offer and completes the accept-producer
// handshake
func (s *Session) acceptOffer(ctx context.Context, gen *generation, offer string) error {
	native, err := gen.pc.CreateAnswer(nil)
	if err != nil {
		return fmt.Errorf("vkcalls: create answer: %w", err)
	}
	if localErr := gen.pc.SetLocalDescription(native); localErr != nil {
		return fmt.Errorf("vkcalls: set local description: %w", localErr)
	}
	shaped, err := ShapeAnswer(offer, native.SDP, gen.shape)
	if err != nil {
		return err
	}
	if _, err := gen.signal.command(ctx, "accept-producer", acceptPayload(offer, shaped, gen.sessionID)); err != nil {
		return err
	}
	select {
	case <-gen.connected:
		return nil
	case <-time.After(connectWait):
		return ErrConnectTimeout
	case <-ctx.Done():
		return fmt.Errorf("vkcalls: connect wait: %w", ctx.Err())
	}
}

func acceptPayload(offer, shaped, sessionID string) map[string]any {
	ssrcs := remoteSSRCs(offer)
	ids := make([]any, 0, len(ssrcs))
	for _, ssrc := range ssrcs {
		ids = append(ids, ssrc)
	}
	return map[string]any{fieldDescription: shaped, "sessionId": sessionID, "ssrcs": ids}
}

// returns the first producer-updated notification, or an empty one on timeout
func waitOffer(ctx context.Context, signal *signalingClient) notification {
	timer := time.NewTimer(offerWait)
	defer timer.Stop()
	for {
		select {
		case note := <-signal.Notifications():
			if note.Notification == noteProducer && note.Description != "" {
				return note
			}
		case <-timer.C:
			return notification{}
		case <-signal.Closed():
			return notification{}
		case <-ctx.Done():
			return notification{}
		}
	}
}

func (s *Session) run(gen *generation, connection notification) {
	others := participantIDs(connection, gen.signal.Self())
	logger.Debugf("vkcalls: connected as <%s>, %d other participants", idTag(gen.signal.Self()), len(others))
	for _, id := range others {
		gen.noteParticipant(id)
	}
	gen.subscribeAll()
	for {
		select {
		case <-gen.signal.membersTold:
			for _, note := range gen.signal.takeMembers() {
				s.onNotification(gen, note)
			}
		case note := <-gen.signal.Notifications():
			s.onNotification(gen, note)
		case <-gen.signal.Closed():
			// the supervisor owns the verdict: a rejoin is asked for, and the
			// session only ends through its limit or the caller's policy
			s.linkLost(gen, reasonSignalingClosed)
			return
		}
	}
}

// follows who is in the conversation, and the SFU's offers
func (s *Session) onNotification(gen *generation, note notification) {
	switch note.Notification {
	case noteJoined, noteMedia:
		// a camera may appear with either: ask for it by key
		if id, err := decimalID(note.ParticipantID); err == nil && id != gen.self() && gen.noteParticipant(id) {
			gen.subscribeAll()
		}
	case noteProducer:
		s.onProducerUpdated(gen, note)
	case noteHungup:
		if id, err := decimalID(note.ParticipantID); err == nil {
			gen.giveBack(id)
		}
	}
}

// answers a renegotiation offer of a new producer session
func (s *Session) onProducerUpdated(gen *generation, note notification) {
	if note.Description == "" {
		return
	}
	if reason, stalled := gen.watch.offer(note.Description); stalled {
		s.linkLost(gen, reason)
		return
	}
	if note.SessionID == gen.sessionID {
		return
	}
	gen.sessionID = note.SessionID
	if err := s.reanswer(gen, note.Description); err != nil {
		logger.Debugf("vkcalls: renegotiation: %v", err)
		s.linkLost(gen, reasonRenegotiation)
	}
}

// handles a renegotiation offer on the established transport: same shaping and
// accept handshake, no second connect wait
func (s *Session) reanswer(gen *generation, offer string) error {
	if gen.pc == nil {
		return ErrSessionClosed
	}
	offer = strings.ReplaceAll(offer, "\r\n", "\n")
	view, err := pionView(offer, s.publishCodecs(), gen.view)
	if err != nil {
		return err
	}
	remote := webrtc.SessionDescription{Type: webrtc.SDPTypeOffer, SDP: view}
	if srdErr := gen.pc.SetRemoteDescription(remote); srdErr != nil {
		return fmt.Errorf("vkcalls: renegotiation remote: %w", srdErr)
	}
	native, err := gen.pc.CreateAnswer(nil)
	if err != nil {
		return fmt.Errorf("vkcalls: renegotiation answer: %w", err)
	}
	if localErr := gen.pc.SetLocalDescription(native); localErr != nil {
		return fmt.Errorf("vkcalls: renegotiation local: %w", localErr)
	}
	shaped, err := ShapeAnswer(offer, native.SDP, gen.shape)
	if err != nil {
		return err
	}
	_, err = gen.signal.command(context.Background(), "accept-producer",
		acceptPayload(offer, shaped, gen.sessionID))
	return err
}

// folds producerNotification registry frames into the stream registry and
// re-subscribes to everything the SFU offers us
func (s *Session) onServiceFrame(gen *generation, data []byte) {
	if len(data) > 0 && data[0] != registryKind && data[0] != 6 && len(data) <= 48 {
		logger.Debugf("vkcalls: service frame kind=%d hex %x", data[0], data)
	}
	entries, err := ParseRegistry(data)
	if errors.Is(err, ErrNotRegistry) {
		return
	}
	if err != nil {
		logger.Debugf("vkcalls: registry frame: %v", err)
		return
	}
	if len(entries) == 0 {
		return
	}
	gen.nameStreams(entries)
	gen.subscribeAll()
}

// takes the next producerCommand sequence number; every command on that channel
// shares one counter, as in the SDK
func (gen *generation) nextSeq() int {
	gen.registryMu.Lock()
	defer gen.registryMu.Unlock()
	return gen.takeSeq()
}

func (gen *generation) takeSeq() int {
	gen.commandSeq++
	return gen.commandSeq % commandSeqMod
}

// reports the consumer's decoded frames every five seconds, the SDK's
// statisticsInterval
func (gen *generation) perfStatLoop() {
	ticker := time.NewTicker(perfStatInterval)
	defer ticker.Stop()
	for {
		select {
		case <-gen.done:
			return
		case <-ticker.C:
		}
		if gen.pc == nil || gen.command == nil || gen.command.ReadyState() != webrtc.DataChannelStateOpen {
			continue
		}
		// Pion never populates FramesDecoded (nothing in the stack decodes), so
		// the honest progression signal is received video packets
		var received uint32
		for _, entry := range gen.pc.GetStats() {
			inbound, ok := entry.(webrtc.InboundRTPStreamStats)
			if !ok || inbound.Kind != kindVideo {
				continue
			}
			received += inbound.PacketsReceived
		}
		frame := encodePerfStatReport(gen.nextSeq(), received, received)
		if err := gen.command.Send(frame); err != nil {
			logger.Debugf("vkcalls: perf stat: %v", err)
			continue
		}
		if reason, stalled := gen.watch.tick(); stalled {
			gen.lose(reason)
		}
	}
}

// asks the session's supervisor for a rejoin on behalf of one connection
// attempt
func (s *Session) reconnectAttempt(gen *generation) {
	if s.closed.Load() || gen.isDone() {
		return
	}
	s.Request(s.closed.Load(), s.reconnecting.Load())
}

// every road out of an attempt the engine takes on its own
func (s *Session) linkLost(gen *generation, reason string) {
	if s.closed.Load() || gen.isDone() {
		return
	}
	if s.profile.watchesStall && gen.lost.CompareAndSwap(false, true) {
		logger.Warnf("vkcalls: link lost (%s) - rejoining as a new guest", reason)
		if cb := s.lostHandler.Load(); cb != nil {
			(*cb)(reason)
		}
	}
	s.reconnectAttempt(gen)
}

func (s *Session) SetLinkLostHandler(cb func(reason string)) {
	if cb == nil {
		s.lostHandler.Store(nil)
		return
	}
	s.lostHandler.Store(&cb)
}

var _ engine.LinkLossSource = (*Session)(nil)

func (gen *generation) isDone() bool {
	select {
	case <-gen.done:
		return true
	default:
		return false
	}
}

func (gen *generation) stop() {
	if gen.done == nil {
		return
	}
	gen.doneOnce.Do(func() { close(gen.done) })
}

func (gen *generation) teardown() {
	gen.stop()
	if gen.pc != nil {
		_ = gen.pc.Close()
	}
	if gen.signal != nil {
		gen.signal.close()
	}
}

func (s *Session) Reconnect(reason string) {
	if s.closed.Load() {
		return
	}
	logger.Debugf("vkcalls: reconnect requested: %s", reason)
	s.Request(s.closed.Load(), s.reconnecting.Load())
}

// tears the current attempt down and joins again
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
		s.mu.Lock()
		s.endpoint = creds.URL
		s.peerID = creds.Extra["peer_id_hint"]
		s.iceJSON = creds.Extra["ice_servers"]
		s.mu.Unlock()
	}
	if err := s.Connect(ctx); err != nil {
		return err
	}
	// the transport re-handshakes the tunnel over the rebuilt carrier when it
	// hears this, the shared contract's successful-reconnect notice
	s.NotifyReconnect()
	return nil
}

func (s *Session) Encodings() []webrtc.RTPEncodingParameters {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]webrtc.RTPEncodingParameters(nil), s.encodings...)
}

// unsupported: the SFU bridges only its known service channels, so payload
// rides the video transport
func (s *Session) Send([]byte) error { return ErrSendUnsupported }

// reports whether the bundled peer connection is connected
func (s *Session) CanSend() bool {
	s.mu.Lock()
	gen := s.gen
	s.mu.Unlock()
	if gen == nil || gen.pc == nil {
		return false
	}
	return gen.pc.ConnectionState() == webrtc.PeerConnectionStateConnected
}

func (s *Session) SubscriberCanSend() bool { return s.CanSend() }

func (s *Session) GetBufferedAmount() uint64 {
	s.mu.Lock()
	gen := s.gen
	s.mu.Unlock()
	if gen == nil || gen.command == nil {
		return 0
	}
	return gen.command.BufferedAmount()
}

// services the session's reconnect requests until ctx ends or the session
// closes
func (s *Session) WatchConnection(ctx context.Context) {
	s.Watch(ctx, s.closeCh)
}

// reports the session's terminal verdict once, through the shared Reconnector's
// callback slot
func (s *Session) end(reason string) {
	s.endOnce.Do(func() { s.SignalEnded(reason) })
}

// ends the session for good: the verdict is about the room
func (s *Session) signalEnded(reason string) {
	s.end(reason)
	s.closed.Store(true)
	s.closeOnce.Do(func() { close(s.closeCh) })
}

// leaves the conversation and frees the peer connection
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

// reads a sender's RTCP until the sender closes, so the RTCP reaches the
// interceptors
func drainRTCP(sender *webrtc.RTPSender) {
	buf := make([]byte, 1500)
	for {
		if _, _, err := sender.Read(buf); err != nil {
			return
		}
	}
}

// a registry key with its participant id replaced by a tag
func streamKind(key string) string {
	head, suffix, _ := strings.Cut(key, ":")
	prefix := strings.TrimRight(head, "0123456789")
	tag := idTag(strings.TrimPrefix(head, prefix))
	if suffix == "" {
		return prefix + "<" + tag + ">"
	}
	return prefix + "<" + tag + ">:" + suffix
}

// tells participant ids apart in a debug log without printing them
func idTag(id string) string {
	sum := sha256.Sum256([]byte(id))
	return hex.EncodeToString(sum[:2])
}

// decodes the provider's ice_servers JSON document; an empty or invalid
// document yields an empty list
func iceServersOf(raw string) []webrtc.ICEServer {
	type serverJSON struct {
		URLs       []string `json:"urls"`
		Username   string   `json:"username"`
		Credential string   `json:"credential"`
	}
	var servers []serverJSON
	if err := json.Unmarshal([]byte(raw), &servers); err != nil {
		return nil
	}
	out := make([]webrtc.ICEServer, 0, len(servers))
	for _, s := range servers {
		if len(s.URLs) == 0 {
			continue
		}
		ice := webrtc.ICEServer{URLs: s.URLs, Username: s.Username, Credential: s.Credential}
		out = append(out, ice)
	}
	return out
}
