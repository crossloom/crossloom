// package goolom implements an engine.Session backed by the Goolom SFU
// signaling protocol
package goolom

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/crossloom/crossloom/transport/rtc/internal/ws"
	"github.com/pion/webrtc/v4"

	"github.com/crossloom/crossloom/transport/rtc/internal/engine"
	"github.com/crossloom/crossloom/transport/rtc/internal/logger"
	"github.com/crossloom/crossloom/transport/rtc/internal/protect"
)

const (
	realDataChannelMessageLimit = 12288
	defaultSendDelayLow         = 2 * time.Millisecond
	defaultSendDelayMax         = 12 * time.Millisecond
	defaultTelemetryInterval    = 20 * time.Second
	// and maxTelemetryInterval bound the cadence the media server asks for
	minTelemetryInterval       = time.Second
	maxTelemetryInterval       = 5 * time.Minute
	defaultBufferHighWaterMark = 512 * 1024

	wsReadTimeout      = 60 * time.Second
	wsWriteTimeout     = 15 * time.Second
	wsHandshakeTimeout = 15 * time.Second
	// caps one signaling frame. gorilla reads without a limit by default
	wsReadLimit = 8 << 20

	keyUID          = "uid"
	keyDescription  = "description"
	keyPcSeq        = "pcSeq"
	keyName         = "name"
	stateTerminated = "terminated"

	credentialKeyRoomID           = "roomID"
	credentialKeyCredentials      = "credentials"
	credentialKeyRoomURL          = "roomURL"
	credentialKeyTelemetryReferer = "telemetryReferer"
)

var (
	ErrDataChannelTimeout      = errors.New("datachannel timeout")
	ErrDataChannelNotReady     = errors.New("datachannel not ready")
	ErrSendQueueClosed         = errors.New("send queue closed")
	ErrSendQueueTimeout        = errors.New("send queue timeout")
	ErrSessionClosed           = errors.New("session closed")
	ErrPeerClosed              = errors.New("peer closed")
	ErrSubscriberMediaTimeout  = errors.New("subscriber media timeout")
	ErrPublisherNotInitialized = errors.New("publisher peer connection not initialized")
	ErrURLRequired             = errors.New("goolom media server URL required")
	ErrRoomIDRequired          = errors.New("goolom room ID required")
	ErrPeerIDRequired          = errors.New("goolom peer ID required")
	ErrNoRefresh               = errors.New("goolom reconnect: no refresh callback supplied")
	ErrWebSocketClosed         = errors.New("goolom signaling websocket closed")
)

type TrafficShape struct {
	MaxMessageSize int
	MinDelay       time.Duration
	MaxDelay       time.Duration
}

type Session struct {
	pion engine.PionSession
	engine.Reconnector
	engine.VideoTrackState

	name             string
	mediaServerURL   string
	peerID           string
	roomID           string
	credentials      string
	roomURL          string // referer for telemetry - opaque to the engine
	telemetryReferer string
	refresh          func(ctx context.Context) (engine.Credentials, error)
	resolver         protect.Lookup

	// owns ws: it serialises the writes (gorilla allows a single concurrent
	// writer) and guards the pointer itself
	wsMu sync.Mutex
	ws   *ws.Conn

	// the peer connections and the data channel are replaced on every reconnect
	// while pion callbacks from the previous generation are still running
	pcSub atomic.Pointer[webrtc.PeerConnection]
	pcPub atomic.Pointer[webrtc.PeerConnection]
	dc    atomic.Pointer[webrtc.DataChannel]

	onData func([]byte)

	closeCh        chan struct{}
	closeOnce      sync.Once
	keepAliveCh    chan struct{}
	telemetryCh    chan struct{}
	sessionCloseCh chan struct{}
	sessionMu      sync.Mutex

	sendQueue       chan []byte
	sendQueueClosed atomic.Bool
	closed          atomic.Bool
	// the one-way flag Close sets. closed is cleared again by Connect on every
	// reconnect
	terminated atomic.Bool
	// guards goClosed, which stops new tracked goroutines once Close has
	// started waiting on wg
	goMu     sync.Mutex
	goClosed bool
	// guards the credential fields below
	credMu          sync.RWMutex
	reconnecting    atomic.Bool
	telemetryActive atomic.Bool

	ackMu      sync.Mutex
	ackWaiters map[string]chan struct{}

	trafficShape TrafficShape

	subscriberReady atomic.Bool
	publisherReady  atomic.Bool

	// guards subscriberConn, which Connect replaces while the callbacks of the
	// previous subscriber PC may still be signalling it
	mediaMu        sync.Mutex
	subscriberConn chan struct{}

	wg sync.WaitGroup
}

// returns the live signaling connection, or nil when there is none
func (s *Session) wsConn() *ws.Conn {
	s.wsMu.Lock()
	defer s.wsMu.Unlock()
	return s.ws
}

func (s *Session) writeJSON(v any) error {
	s.wsMu.Lock()
	defer s.wsMu.Unlock()
	if s.ws == nil {
		return ErrWebSocketClosed
	}
	_ = s.ws.SetWriteDeadline(time.Now().Add(wsWriteTimeout))
	if err := s.ws.WriteJSON(v); err != nil {
		return fmt.Errorf("ws write: %w", err)
	}
	return nil
}

// starts a tracked goroutine unless Close has started waiting. sync.WaitGroup
// forbids a positive Add from a zero counter concurrent with Wait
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

// returns the identity fields (peer ID, room ID, referer) under one read lock
// so a concurrent refresh cannot tear them apart
func (s *Session) credentialSnapshot() (string, string, string) {
	s.credMu.RLock()
	defer s.credMu.RUnlock()
	return s.peerID, s.roomID, s.telemetryReferer
}

// returns the peer ID, room ID and credentials the join message carries
func (s *Session) joinCredentials() (string, string, string) {
	s.credMu.RLock()
	defer s.credMu.RUnlock()
	return s.peerID, s.roomID, s.credentials
}

func (s *Session) signalingURL() string {
	s.credMu.RLock()
	defer s.credMu.RUnlock()
	return s.mediaServerURL
}

func (s *Session) stopLaunching() {
	s.goMu.Lock()
	s.goClosed = true
	s.goMu.Unlock()
}

// returns the live subscriber PeerConnection, or nil before setup
func (s *Session) subPC() *webrtc.PeerConnection { return s.pcSub.Load() }

// returns the live publisher PeerConnection, or nil before setup
func (s *Session) pubPC() *webrtc.PeerConnection { return s.pcPub.Load() }

// returns the live data channel, or nil when the session carries no byte stream
func (s *Session) dataChannel() *webrtc.DataChannel { return s.dc.Load() }

func (s *Session) signalSubscriberConn() {
	s.mediaMu.Lock()
	engine.CloseSignal(s.subscriberConn)
	s.mediaMu.Unlock()
}

func (s *Session) subscriberConnCh() <-chan struct{} {
	s.mediaMu.Lock()
	defer s.mediaMu.Unlock()
	return s.subscriberConn
}

func New(_ context.Context, cfg engine.Config) (engine.Session, error) {
	if err := engine.ValidateDTLSProfile(cfg.DTLSProfile); err != nil {
		return nil, fmt.Errorf("goolom: %w", err)
	}
	if cfg.URL == "" {
		return nil, ErrURLRequired
	}
	peerID := cfg.Token
	if peerID == "" {
		return nil, ErrPeerIDRequired
	}
	roomID := ""
	credentials := ""
	roomURL := ""
	telemetryReferer := ""
	if cfg.Extra != nil {
		roomID = cfg.Extra[credentialKeyRoomID]
		credentials = cfg.Extra[credentialKeyCredentials]
		roomURL = cfg.Extra[credentialKeyRoomURL]
		telemetryReferer = cfg.Extra[credentialKeyTelemetryReferer]
	}
	if roomID == "" {
		return nil, ErrRoomIDRequired
	}
	if telemetryReferer == "" {
		telemetryReferer = roomURL
	}

	s := &Session{
		name:             cfg.Name,
		mediaServerURL:   cfg.URL,
		peerID:           peerID,
		roomID:           roomID,
		credentials:      credentials,
		roomURL:          roomURL,
		telemetryReferer: telemetryReferer,
		refresh:          cfg.Refresh,
		resolver:         cfg.Resolver,
		pion:             cfg.Pion(),
		onData:           cfg.OnData,
		closeCh:          make(chan struct{}),
		keepAliveCh:      make(chan struct{}),
		sessionCloseCh:   make(chan struct{}),
		telemetryCh:      make(chan struct{}, 1),
		sendQueue:        make(chan []byte, engine.DefaultSendQueueSize),
		ackWaiters:       make(map[string]chan struct{}),
		subscriberConn:   make(chan struct{}),
		trafficShape: TrafficShape{
			MaxMessageSize: realDataChannelMessageLimit,
			MinDelay:       defaultSendDelayLow,
			MaxDelay:       defaultSendDelayMax,
		},
	}
	s.Configure(engine.ReconnectorConfig{
		MaxAttempts: 10,
		Reconnect:   s.reconnect,
		OnError: func(err error) {
			logger.Debugf("reconnect failed: %v", err)
		},
		OnLimit:     s.signalEnded,
		LimitReason: "reconnect limit reached",
	})
	return s, nil
}

func (s *Session) SetTrafficShape(shape TrafficShape) {
	if shape.MaxMessageSize <= 0 {
		shape.MaxMessageSize = realDataChannelMessageLimit
	}
	if shape.MaxDelay < shape.MinDelay {
		shape.MaxDelay = shape.MinDelay
	}
	s.trafficShape = shape
}

func (s *Session) Send(data []byte) error {
	if dc := s.dataChannel(); dc == nil || dc.ReadyState() != webrtc.DataChannelStateOpen {
		return ErrDataChannelNotReady
	}
	if s.sendQueueClosed.Load() {
		return ErrSendQueueClosed
	}
	select {
	case s.sendQueue <- data:
		return nil
	case <-time.After(50 * time.Millisecond):
		return ErrSendQueueTimeout
	}
}

func (s *Session) GetBufferedAmount() uint64 {
	if dc := s.dataChannel(); dc != nil {
		return dc.BufferedAmount()
	}
	return 0
}

func (s *Session) SubscriberCanSend() bool {
	return !s.closed.Load() && s.subscriberReady.Load()
}

func (s *Session) CanSend() bool {
	if s.onData == nil {
		// publisherReady is intentionally not checked
		return !s.closed.Load() && s.subscriberReady.Load()
	}
	if dc := s.dataChannel(); dc == nil || dc.ReadyState() != webrtc.DataChannelStateOpen {
		return false
	}
	return len(s.sendQueue) < engine.DefaultSendQueueCapHard
}

// adds a video track to the publisher peer connection
func (s *Session) AddVideoTrack(track webrtc.TrackLocal) error {
	s.StoreVideoTrack(track)

	pub := s.pubPC()
	if pub == nil {
		return nil
	}
	if _, err := pub.AddTrack(track); err != nil {
		return fmt.Errorf("failed to add track: %w", err)
	}
	return nil
}

func (s *Session) hasLocalVideoTracks() bool {
	return s.HasVideoTracks()
}

func (s *Session) videoTrackHandler() func(*webrtc.TrackRemote, *webrtc.RTPReceiver) {
	return s.VideoTrackHandler()
}

func (s *Session) attachPendingVideoTracks(pub *webrtc.PeerConnection) error {
	var attachErr error
	s.RangeVideoTracks(func(track webrtc.TrackLocal, _ bool) {
		if attachErr != nil {
			return
		}
		sender, err := pub.AddTrack(track)
		if err != nil {
			attachErr = fmt.Errorf("add video track: %w", err)
			return
		}
		s.drainPublisherRTCP(sender)
	})
	return attachErr
}

// reads (and discards) RTCP feedback the SFU sends for our published track
func (s *Session) drainPublisherRTCP(sender *webrtc.RTPSender) {
	if sender == nil {
		return
	}
	go engine.DrainRTCP(sender)
}
