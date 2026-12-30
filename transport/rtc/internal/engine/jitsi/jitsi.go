// package jitsi implements an engine.Session backed by Jitsi Meet's XMPP,
// Jingle, colibri-ws, SCTP, and WebRTC protocols
package jitsi

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/crossloom/crossloom/transport/rtc/internal/j"
	"github.com/pion/webrtc/v4"

	"github.com/crossloom/crossloom/transport/rtc/internal/engine"
	"github.com/crossloom/crossloom/transport/rtc/internal/logger"
	"github.com/crossloom/crossloom/transport/rtc/internal/protect"
	"github.com/crossloom/crossloom/transport/rtc/internal/relaywin"
	"github.com/crossloom/crossloom/transport/rtc/internal/ws"
)

const (
	defaultNick       = "Guest"
	credentialKeyRoom = "room"
	// carries a signalling URL
	credentialKeySignal = "signal"
	// names the bridge frame format of the credentials: absent is plain jitsi's
	// OLR1, frameSequenced is Talk's OLR2
	credentialKeyFrame = "frame"
	// the frame mode of a Kontur Talk session
	frameSequenced = "seq1"
	maxReconnects  = 5
	// bounds what waits for the bridge, per destination
	defaultSendQueueSize = 4
	// how long an untouched per-peer queue lives
	peerQueueIdle = time.Minute
)

var (
	ErrSessionClosed    = errors.New("jitsi session closed")
	ErrBridgeNotReady   = errors.New("jitsi bridge not ready")
	ErrSendTooLarge     = errors.New("jitsi payload exceeds bridge max-message-size")
	ErrHostRequired     = errors.New("jitsi host required")
	ErrRoomRequired     = errors.New("jitsi room required")
	ErrSignalURL        = errors.New("jitsi signalling URL refused")
	ErrUnknownFrameMode = errors.New("jitsi frame mode refused")
	errNoPeer           = errors.New("no peer in room")
)

type Session struct {
	engine.Reconnector
	engine.VideoTrackState

	// guards host, room and signalURL, which a refresh replaces; read them
	// through target
	credMu     sync.RWMutex
	host       string
	room       string
	name       string
	resolver   protect.Lookup
	pion       engine.PionSession
	httpClient *http.Client
	dialer     ws.Dialer
	// times config.js discovery; its zero fields take the constants
	configJSLimits configJSLimits
	// the signalling WebSocket URL of credentials that carry one (Kontur Talk)
	signalURL string
	// the signal session's TURN rotation (turnhosts.go)
	turns turnRotation
	// how long a relay pair may take to bring SCTP up; zero takes
	// relaySCTPDeadline
	relayDeadline time.Duration
	// the session's current attempt (turnhosts.go); a bridge wait that ends for
	// another one asks for nothing
	cur atomic.Pointer[attempt]
	// stands in for the library's bridge wait in tests; nil means the real one
	waitSCTP func(ctx context.Context, jSess *j.Session) error
	// set while a bridge SCTP is being opened on the current peer connection
	sctpPending atomic.Bool
	// the session's frame mode, fixed by New from the first credentials
	sequenced bool
	seqMu     sync.Mutex
	seqOut    map[string]*seqLane
	seqIn     map[string]*seqStream
	seqTick   uint64
	// stands in for the clock of the reset repeat in tests
	seqNow func() time.Time
	// issues fresh credentials before every rejoin; nil keeps the session's own
	refresh func(context.Context) (engine.Credentials, error)

	onData              func([]byte)
	onPeerData          func(peerID string, data []byte)
	requireTargetedPeer bool
	jSess               atomic.Pointer[j.Session]
	jSessMu             sync.Mutex
	jSessReady          chan struct{}

	pcMu          sync.Mutex
	pc            *webrtc.PeerConnection
	pcCtx         context.Context
	pcCancel      context.CancelFunc
	trickleCancel context.CancelFunc

	sendQueue chan []byte
	// stands in for bridgeBacklog in tests; nil means the real gauge
	backlogGauge func() int
	// stands in for the bridge in tests
	sendHook func(to string, frame []byte) error
	// holds the end-to-end window toward each destination, sized per leg
	// (internal/relaywin), see relaywindow.go
	relayWins   *relaywin.Windows
	relayTiming relaywin.Timing
	// stands in for the session's RequestVideo in tests; nil means the real one
	askVideo func(ctx context.Context, jSess *j.Session) error
	// peerQueues holds one bounded queue per addressed peer
	peerQueueMu  sync.Mutex
	peerQueues   map[string]*peerQueue
	peerWake     chan struct{}
	bridgeReady  atomic.Bool
	bridgeGen    atomic.Uint64
	closed       atomic.Bool
	reconnecting atomic.Bool

	goMu sync.Mutex
	// admits one recvLoop at a time; see recvLoop
	recvMu   sync.Mutex
	goClosed bool

	lastReconnectAt atomic.Int64
	localEpoch      atomic.Uint32
	peerEpoch       atomic.Uint32
	peerEndpoint    atomic.Pointer[string]
	// the latch (the pointer held in peerEndpoint) that the occupant list has
	// named; see serverMissing
	peerEndpointListed atomic.Pointer[string]
	// stands in for the live session's endpoint list in tests
	occupants     func() []string
	presenceEvery time.Duration
	// when a frame last arrived from the latched endpoint, in unix nanoseconds;
	// see broadcastTarget
	peerEndpointSeen atomic.Int64
	peerEpochMu      sync.Mutex
	peerEpochs       map[string]uint32
	// which endpoint owns which source, as the session's stanzas announce them
	sourceOwners atomic.Pointer[map[uint32]string]

	done     chan struct{}
	doneOnce sync.Once
	cancel   context.CancelFunc
	runCtx   context.Context
	wg       sync.WaitGroup
}

// one peer's share of the bridge, with the bookkeeping that lets it be dropped
// safely
type peerQueue struct {
	ch       chan []byte
	refs     int
	lastUsed time.Time
}

func New(_ context.Context, cfg engine.Config) (engine.Session, error) {
	host := normaliseHost(cfg.URL)
	if host == "" {
		return nil, ErrHostRequired
	}
	var room string
	if cfg.Extra != nil {
		room = strings.TrimSpace(cfg.Extra[credentialKeyRoom])
	}
	if room == "" {
		return nil, ErrRoomRequired
	}
	var signalURL string
	if cfg.Extra != nil {
		signalURL = strings.TrimSpace(cfg.Extra[credentialKeySignal])
	}
	if err := checkSignalURL(signalURL); err != nil {
		return nil, err
	}
	var frameMode string
	if cfg.Extra != nil {
		frameMode = strings.TrimSpace(cfg.Extra[credentialKeyFrame])
	}
	if frameMode != "" && frameMode != frameSequenced {
		return nil, ErrUnknownFrameMode
	}
	name := sanitiseNick(cfg.Name)
	if name == "" {
		name = defaultNick
	}

	timing := sessionRelayTiming()
	runCtx, cancel := context.WithCancel(context.Background())
	s := &Session{
		host:                host,
		room:                room,
		signalURL:           signalURL,
		sequenced:           frameMode == frameSequenced,
		seqOut:              make(map[string]*seqLane),
		seqIn:               make(map[string]*seqStream),
		refresh:             cfg.Refresh,
		name:                name,
		resolver:            cfg.Resolver,
		pion:                cfg.Pion(),
		httpClient:          protect.NewHTTPClient(cfg.Resolver),
		dialer:              protect.NewWebSocketDialer(0, cfg.Resolver),
		onData:              cfg.OnData,
		onPeerData:          cfg.OnPeerData,
		requireTargetedPeer: cfg.RequireTargetedPeer,
		sendQueue:           make(chan []byte, defaultSendQueueSize),
		peerQueues:          make(map[string]*peerQueue),
		relayTiming:         timing,
		relayWins:           relaywin.New(timing),
		peerWake:            make(chan struct{}, 1),
		peerEpochs:          make(map[string]uint32),
		jSessReady:          make(chan struct{}),
		done:                make(chan struct{}),
		cancel:              cancel,
		runCtx:              runCtx,
	}
	s.Configure(engine.ReconnectorConfig{
		MaxAttempts:   maxReconnects,
		CountFailures: true,
		Reconnect: func(ctx context.Context) error {
			err := s.reconnect(ctx)
			if errors.Is(err, errNoPeer) {
				logger.Infof("jitsi: waiting for peer in room (not a failure)")
			}
			return err
		},
		IsNonFailure: func(err error) bool {
			return errors.Is(err, errNoPeer)
		},
		OnError: func(err error) {
			logger.Warnf("jitsi reconnect failed: %v", err)
		},
		OnLimit:     s.signalEnded,
		LimitReason: "jitsi reconnect limit reached",
	})
	s.localEpoch.Store(randomEpoch())
	return s, nil
}

// starts a tracked goroutine unless Close has started waiting
func (s *Session) goLaunch(fn func()) {
	s.goMu.Lock()
	if s.goClosed {
		s.goMu.Unlock()
		return
	}
	s.wg.Add(1)
	s.goMu.Unlock()

	go func() {
		defer s.wg.Done()
		fn()
	}()
}

func (s *Session) stopLaunching() {
	s.goMu.Lock()
	s.goClosed = true
	s.goMu.Unlock()
}

// joins the MUC and waits for Jicofo asynchronously because Jicofo only sends
// session-initiate after another participant joins
func (s *Session) Connect(ctx context.Context) error {
	if s.closed.Load() {
		return ErrSessionClosed
	}

	logger.Infof("jitsi: joining MUC %s as %s …", s.where(), s.name)
	jSess, err := s.joinMUC(ctx)
	if err != nil {
		return err
	}
	s.setJSession(jSess)
	logger.Infof("jitsi: MUC joined %s; waiting for peer …", s.where())

	s.goLaunch(s.sendLoop)
	s.goLaunch(s.recvLoop)
	s.goLaunch(s.waitForJingle)
	s.goLaunch(s.bridgeKeepalive)
	s.goLaunch(s.xmppKeepalive)
	s.goLaunch(s.watchPeerPresence)
	return nil
}

// terminates media before leaving the MUC, matching Jitsi's graceful leave
// order and preventing new tracked goroutines before Wait starts
func (s *Session) Close() error {
	if !s.closed.CompareAndSwap(false, true) {
		return nil
	}

	jSess := s.jSess.Load()
	s.pcMu.Lock()
	pc := s.pc
	s.pc = nil
	pcCancel := s.pcCancel
	s.pcCancel = nil
	s.pcCtx = nil
	s.pcMu.Unlock()
	if pcCancel != nil {
		pcCancel()
	}
	if pc != nil {
		_ = pc.Close()
	}
	if jSess != nil {
		s.closeJSession(jSess)
	}
	s.setJSession(nil)
	s.bridgeReady.Store(false)

	if s.cancel != nil {
		s.cancel()
	}
	s.doneOnce.Do(func() { close(s.done) })
	s.stopLaunching()

	stopped := make(chan struct{})
	go func() {
		s.wg.Wait()
		close(stopped)
	}()
	select {
	case <-stopped:
	case <-time.After(2 * time.Second):
	}
	return nil
}

// clears endpoint and epoch binding after an upper-layer handshake failure
func (s *Session) ResetPeer() {
	s.peerEndpoint.Store(nil)
	s.peerEpoch.Store(0)
	s.resetPeerEpochs()
}

func (s *Session) notifyReconnect() {
	s.NotifyReconnect()
}

func (s *Session) WatchConnection(ctx context.Context) {
	s.Watch(ctx, s.done)
}

// requests a bridge rebuild from the shared supervisor
func (s *Session) Reconnect(reason string) {
	s.requestReconnect(reason)
}

// reports whether the configured byte or video path is ready
func (s *Session) CanSend() bool {
	if s.closed.Load() {
		return false
	}
	if s.onData == nil && s.onPeerData == nil {
		s.pcMu.Lock()
		ready := s.pc != nil && s.pc.ConnectionState() == webrtc.PeerConnectionStateConnected
		s.pcMu.Unlock()
		return ready
	}
	return s.bridgeReady.Load()
}

// reports whether the subscriber path is ready to send
func (s *Session) SubscriberCanSend() bool {
	return s.CanSend()
}

// estimates bytes pending in the bridge's message queue
func (s *Session) GetBufferedAmount() uint64 {
	jSess := s.jSess.Load()
	if jSess == nil {
		return 0
	}
	depth := jSess.BridgeSendQueueDepth()
	if depth <= 0 {
		return 0
	}
	return uint64(depth) * uint64(bridgeMaxMessageSize)
}

// publishes a track immediately when a PC is live, or stores it for the next
// negotiation otherwise
func (s *Session) AddVideoTrack(track webrtc.TrackLocal) error {
	s.StoreVideoTrack(track)

	s.pcMu.Lock()
	pc := s.pc
	s.pcMu.Unlock()
	if pc == nil {
		return nil
	}
	sender, err := pc.AddTrack(track)
	if err != nil {
		return fmt.Errorf("add track: %w", err)
	}
	s.drainSenderRTCP(sender)
	return nil
}

func (s *Session) signalEnded(reason string) {
	s.bridgeReady.Store(false)
	s.SignalEnded(reason)
}

// accepts "" (a plain session) or a wss:// URL with a host that holds nothing
// the library's config.js reading could mistake for the end of the string
func checkSignalURL(signal string) error {
	if signal == "" {
		return nil
	}
	if strings.ContainsFunc(signal, func(r rune) bool {
		return r < 0x20 || r == 0x7f || strings.ContainsRune("'\"\\<>;, ", r)
	}) {
		return fmt.Errorf("%w: it holds a character a config.js cannot carry", ErrSignalURL)
	}
	u, err := url.Parse(signal)
	if err != nil || u.Scheme != "wss" || u.Host == "" {
		return fmt.Errorf("%w: it is not a wss URL with a host", ErrSignalURL)
	}
	return nil
}
