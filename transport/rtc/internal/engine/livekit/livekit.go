// package livekit implements an engine.Session backed by the LiveKit SFU
// protocol via the upstream livekit/server-sdk-go client
package livekit

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pion/webrtc/v4"

	"github.com/crossloom/crossloom/transport/rtc/internal/engine"
	"github.com/crossloom/crossloom/transport/rtc/internal/lk"
	"github.com/crossloom/crossloom/transport/rtc/internal/logger"
	"github.com/crossloom/crossloom/transport/rtc/internal/protect"
)

const (
	dataPublishTopic = "olcrtc"
	// carries the lossy lane: unreliable data packets the receiver hands to
	// OnDatagram instead of the byte stream
	datagramPublishTopic = "olcrtc.udp"
	videoTrackName       = "videochannel"
	maxReconnects        = 10

	// how long disconnect() lets the SFU act on our LEAVE_REQUEST before
	// returning
	leaveGrace = 2 * time.Second

	// bounds how long the send worker waits for the room to reach the connected
	// state before giving up on a queued payload
	roomReadyTimeout = 60 * time.Second
	roomReadyPoll    = 50 * time.Millisecond

	publishRateLimit = 1_200_000

	connectTimeout = 25 * time.Second
)

var (
	ErrSessionClosed    = errors.New("livekit session closed")
	ErrSendQueueFull    = errors.New("livekit send queue full")
	ErrRoomNotConnected = errors.New("livekit room not connected")
	ErrURLRequired      = errors.New("livekit signaling URL required")
	ErrTokenRequired    = errors.New("livekit access token required")
)

type roomHandle interface {
	publishData(data []byte, to string) error
	publishDatagram(data []byte, peerID string) error
	publishTrack(track webrtc.TrackLocal) error
	unpublishLocalTracks()
	disconnect()
	connected() bool
	// closed once disconnect has begun
	left() <-chan struct{}
	// a data publish would go out now
	publisherReady() bool
	disconnectReason() string
}

type sdkRoom struct{ *lk.Room }

func (r sdkRoom) publishData(p []byte, to string) error {
	return r.Send(dataPublishTopic, p, true, to)
}
func (r sdkRoom) publishDatagram(p []byte, to string) error {
	return r.Send(datagramPublishTopic, p, false, to)
}
func (r sdkRoom) publishTrack(t webrtc.TrackLocal) error { return r.Publish(t, videoTrackName) }
func (r sdkRoom) unpublishLocalTracks()                  { r.Unpublish() }
func (r sdkRoom) connected() bool                        { return r.Connected() }
func (r sdkRoom) left() <-chan struct{}                  { return r.Done() }
func (r sdkRoom) publisherReady() bool                   { return r.PublisherReady() }
func (r sdkRoom) disconnectReason() string               { return r.Reason() }

// gives the server a moment to act on our leave, so that the next join does
// not meet the old participant
func (r sdkRoom) disconnect() {
	select {
	case <-r.Done():
		return
	default:
	}
	r.Close()
	time.Sleep(leaveGrace)
}

type connectRoomFunc func(ctx context.Context, c lk.Config) (roomHandle, error)

func connectSDKRoom(ctx context.Context, c lk.Config) (roomHandle, error) {
	room, err := lk.Join(ctx, c)
	if err != nil {
		return nil, err
	}
	return sdkRoom{room}, nil
}

type outgoing struct {
	to   string
	data []byte
}

type Session struct {
	engine.Reconnector
	engine.VideoTrackState

	url         string
	token       string
	refresh     func(ctx context.Context) (engine.Credentials, error)
	connectRoom connectRoomFunc
	config      lk.Config
	room        roomHandle
	roomMu      sync.RWMutex
	onData      func([]byte)
	onPeerData  func(from string, p []byte)
	onDatagram  func([]byte)
	// when set, receives datagrams with their sender's identity
	onPeerDatagram func(peerID string, data []byte)
	closeCh        chan struct{}
	sendQueue      chan outgoing
	closed         atomic.Bool
	reconnecting   atomic.Bool
	done           chan struct{}
	queuedBytes    atomic.Int64
	joinTimeout    time.Duration
	// counts joins; a room's OnDisconnected acts only while its join is the
	// latest
	joinGen        atomic.Uint64
	roomReady      time.Duration
	shutdownOnce   sync.Once
	sendWorkerOnce sync.Once
	wg             sync.WaitGroup
}

func New(_ context.Context, cfg engine.Config) (engine.Session, error) {
	if cfg.URL == "" {
		return nil, ErrURLRequired
	}
	if cfg.Token == "" {
		return nil, ErrTokenRequired
	}
	dialer := protect.NewWebSocketDialer(0, cfg.Resolver)
	applySettings, err := engine.NewPionSettings(cfg.Pion().Options(engine.PionSettingsOptions{
		Resolver:    cfg.Resolver,
		ProxyDialer: true,
	}))
	if err != nil {
		return nil, err
	}
	s := &Session{
		url:         cfg.URL,
		token:       cfg.Token,
		refresh:     cfg.Refresh,
		connectRoom: connectSDKRoom,
		config:      lk.Config{Dialer: &dialer, Settings: applySettings},
		onData:      cfg.OnData,
		onPeerData:  cfg.OnPeerData,
		onDatagram:  cfg.OnDatagram,
		// onPeerDatagram is set below so the field list stays aligned
		closeCh:   make(chan struct{}),
		sendQueue: make(chan outgoing, engine.DefaultSendQueueSize),
		done:      make(chan struct{}),
	}
	s.onPeerDatagram = cfg.OnPeerDatagram
	s.Configure(engine.ReconnectorConfig{
		MaxAttempts: maxReconnects,
		Reconnect:   s.reconnect,
		OnError: func(err error) {
			logger.Debugf("livekit reconnect failed: %v", err)
		},
		OnLimit:     s.signalEnded,
		LimitReason: "reconnect limit reached",
	})
	return s, nil
}

func (s *Session) Connect(ctx context.Context) error {
	s.closed.Store(false)
	if err := s.connectSession(ctx); err != nil {
		return err
	}
	s.startSendWorker()
	return nil
}

func (s *Session) connectSession(ctx context.Context) error {
	gen := s.joinGen.Add(1)
	var joined atomic.Pointer[roomHandle]
	c := s.config
	c.URL, c.Token, c.Timeout = s.url, s.token, connectTimeout
	if s.joinTimeout > 0 {
		c.Timeout = s.joinTimeout
	}
	c.OnData = s.handleData
	c.OnTrack = func(track *webrtc.TrackRemote, receiver *webrtc.RTPReceiver) {
		if cb := s.VideoTrackHandler(); cb != nil && track.Kind() == webrtc.RTPCodecTypeVideo {
			cb(track, receiver)
		}
	}
	c.OnLost = func() {
		if s.joinGen.Load() != gen || s.closed.Load() || s.reconnecting.Load() {
			return
		}
		var room roomHandle
		if p := joined.Load(); p != nil {
			room = *p
		}
		logRoomDropped(room)
		if !s.queueReconnect() {
			s.signalEnded("disconnected from livekit")
		}
	}
	c.OnResuming = func() {
		if s.joinGen.Load() == gen {
			logger.Infof("livekit: connection to the room lost, resuming")
		}
	}
	c.OnResumed = func() {
		if s.joinGen.Load() == gen {
			logger.Infof("livekit: connection to the room resumed")
		}
	}

	room, err := s.joinRoom(ctx, func(ctx context.Context) (roomHandle, error) { return s.connectRoom(ctx, c) })
	if err != nil {
		return fmt.Errorf("connect to room: %w", err)
	}
	joined.Store(&room)

	if !s.setRoom(room) {
		go room.disconnect()
		return ErrSessionClosed
	}
	return s.publishPendingTracks()
}

// says why the room ended the session, as the server put it
func logRoomDropped(room roomHandle) {
	reason := "UNKNOWN_REASON"
	if room != nil {
		reason = room.disconnectReason()
	}
	logger.Infof("livekit: disconnected from the room, reason=%s", reason)
}

// joinRoom joins until ctx ends or the session is closed
func (s *Session) joinRoom(
	ctx context.Context, join func(context.Context) (roomHandle, error),
) (roomHandle, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	go func() {
		select {
		case <-s.done:
			cancel()
		case <-ctx.Done():
		}
	}()
	room, err := join(ctx)
	if err != nil {
		select {
		case <-s.done:
			return nil, ErrSessionClosed
		default:
		}
	}
	return room, err
}

// the datagram topic is the lossy lane, everything else is the byte stream
func (s *Session) handleData(from, topic string, p []byte) {
	if topic == datagramPublishTopic {
		switch {
		case s.onPeerDatagram != nil && from != "":
			s.onPeerDatagram(from, p)
		case s.onDatagram != nil:
			s.onDatagram(p)
		}
		return
	}
	switch {
	case s.onPeerData != nil && from != "":
		s.onPeerData(from, p)
	case s.onData != nil:
		s.onData(p)
	}
}

func (s *Session) publishPendingTracks() error {
	room := s.currentRoom()
	if room == nil {
		return ErrRoomNotConnected
	}
	var publishErr error
	s.RangeVideoTracks(func(track webrtc.TrackLocal, _ bool) {
		if publishErr != nil {
			return
		}
		if err := room.publishTrack(track); err != nil {
			publishErr = fmt.Errorf("failed to publish track: %w", err)
		}
	})
	return publishErr
}

func (s *Session) startSendWorker() {
	s.sendWorkerOnce.Do(func() {
		s.wg.Add(1)
		go s.processSendQueue()
	})
}

func (s *Session) processSendQueue() {
	defer s.wg.Done()
	for {
		select {
		case <-s.done:
			return
		case m, ok := <-s.sendQueue:
			if !ok {
				return
			}
			s.queuedBytes.Add(-int64(len(m.data)))
			room, err := s.waitForConnectedRoom()
			if err != nil {
				if errors.Is(err, ErrSessionClosed) {
					return
				}
				logger.Warnf("livekit dropping %d bytes: %v", len(m.data), err)
				continue
			}
			if err := s.publish(room, m); err != nil {
				if errors.Is(err, ErrSessionClosed) {
					return
				}
				logger.Warnf("livekit publish data error: %v", err)
			}
		}
	}
}

// hands data to room and waits for the SDK to take it, for the session to close
// or for the room to be left, whichever comes first
func (s *Session) publish(room roomHandle, m outgoing) error {
	published := make(chan error, 1)
	go func() { published <- room.publishData(m.data, m.to) }()
	select {
	case err := <-published:
		return err
	case <-s.done:
		return ErrSessionClosed
	case <-room.left():
		return fmt.Errorf("%w: left with a publish still waiting on it", ErrRoomNotConnected)
	}
}

// blocks until the room is connected, the session shuts down
// (ErrSessionClosed), or roomReadyTimeout elapses (ErrRoomNotConnected)
func (s *Session) waitForConnectedRoom() (roomHandle, error) {
	timeout := roomReadyTimeout
	if s.roomReady > 0 {
		timeout = s.roomReady
	}
	deadline := time.NewTimer(timeout)
	defer deadline.Stop()
	ticker := time.NewTicker(roomReadyPoll)
	defer ticker.Stop()
	for {
		room := s.currentRoom()
		if room != nil && room.connected() {
			return room, nil
		}
		select {
		case <-s.done:
			return nil, ErrSessionClosed
		case <-deadline.C:
			return nil, fmt.Errorf("%w after %s", ErrRoomNotConnected, timeout)
		case <-ticker.C:
		}
	}
}

func (s *Session) Send(data []byte) error { return s.SendTo("", data) }

func (s *Session) SendTo(peerID string, data []byte) error {
	if s.closed.Load() {
		return ErrSessionClosed
	}
	select {
	case s.sendQueue <- outgoing{peerID, data}:
		s.queuedBytes.Add(int64(len(data)))
		return nil
	default:
		return ErrSendQueueFull
	}
}

// publishes one unordered, lossy data packet to the room
func (s *Session) SendDatagram(data []byte) error {
	return s.SendDatagramTo("", data)
}

// publishes one unordered, lossy data packet to a participant
func (s *Session) SendDatagramTo(peerID string, data []byte) error {
	if s.closed.Load() {
		return ErrSessionClosed
	}
	room := s.currentRoom()
	if room == nil || !room.connected() || !room.publisherReady() {
		return ErrRoomNotConnected
	}
	return room.publishDatagram(data, peerID)
}

// reports whether a datagram would be published now
func (s *Session) DatagramCanSend() bool {
	if !s.CanSend() {
		return false
	}
	room := s.currentRoom()
	return room != nil && room.publisherReady()
}

// the ceiling a transport on this engine keeps its media under; see
// publishRateLimit
func (s *Session) PublishRateLimit() int { return publishRateLimit }

func (s *Session) Close() error {
	s.closed.Store(true)
	s.shutdown()
	return nil
}

func (s *Session) shutdown() {
	s.shutdownOnce.Do(func() {
		engine.CloseSignal(s.closeCh)
		engine.CloseSignal(s.done)
		if room := s.swapRoom(nil); room != nil {
			room.unpublishLocalTracks()
			room.disconnect()
		}
		s.wg.Wait()
	})
}

// monitors the connection lifecycle and reconnects as needed
func (s *Session) WatchConnection(ctx context.Context) {
	s.Watch(ctx, s.closeCh)
}

func (s *Session) reconnect(ctx context.Context) error {
	if err := s.rejoin(ctx); err != nil {
		return err
	}
	s.NotifyReconnect()
	return nil
}

// leaves the room and joins it again on refreshed credentials
func (s *Session) rejoin(ctx context.Context) error {
	s.reconnecting.Store(true)
	defer s.reconnecting.Store(false)

	if room := s.swapRoom(nil); room != nil {
		room.unpublishLocalTracks()
		room.disconnect()
	}

	if s.refresh != nil {
		creds, err := s.refresh(ctx)
		if err != nil {
			return fmt.Errorf("refresh credentials: %w", err)
		}
		engine.ApplyRefreshedCredentials(creds, &s.url, &s.token, nil)
	}

	return s.connectSession(ctx)
}

func (s *Session) queueReconnect() bool {
	return s.Request(s.closed.Load(), s.reconnecting.Load()) != engine.ReconnectRejected
}

// asks the LiveKit session to tear down its room handle and rejoin
func (s *Session) Reconnect(reason string) {
	if s.closed.Load() {
		return
	}
	logger.Infof("livekit reconnect requested: %s", reason)
	s.queueReconnect()
}

func (s *Session) signalEnded(reason string) {
	s.closed.Store(true)
	s.shutdown()
	s.SignalEnded(reason)
}

// reports whether the session is ready to accept data
func (s *Session) CanSend() bool {
	if s.closed.Load() || s.reconnecting.Load() || len(s.sendQueue) >= engine.DefaultSendQueueCapHard {
		return false
	}
	room := s.currentRoom()
	return room != nil && room.connected()
}

// reports whether the subscriber path is ready to send
func (s *Session) SubscriberCanSend() bool { return s.CanSend() }

// reports the bytes queued in this engine's outbound channel and nothing else
func (s *Session) GetBufferedAmount() uint64 {
	queued := s.queuedBytes.Load()
	if queued <= 0 {
		return 0
	}
	return uint64(queued)
}

func (s *Session) AddVideoTrack(track webrtc.TrackLocal) error {
	s.StoreVideoTrack(track)

	room := s.currentRoom()
	if room == nil {
		return nil
	}
	if err := room.publishTrack(track); err != nil {
		return fmt.Errorf("failed to publish track: %w", err)
	}
	return nil
}

func (s *Session) currentRoom() roomHandle {
	s.roomMu.RLock()
	defer s.roomMu.RUnlock()
	return s.room
}

func (s *Session) setRoom(room roomHandle) bool {
	s.roomMu.Lock()
	defer s.roomMu.Unlock()
	select {
	case <-s.done:
		return false
	default:
	}
	s.room = room
	return true
}

func (s *Session) swapRoom(room roomHandle) roomHandle {
	s.roomMu.Lock()
	defer s.roomMu.Unlock()
	old := s.room
	s.room = room
	return old
}
