package goolom

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/crossloom/crossloom/transport/rtc/internal/uuid"
	"github.com/crossloom/crossloom/transport/rtc/internal/ws"
	"github.com/pion/webrtc/v4"

	"github.com/crossloom/crossloom/transport/rtc/internal/engine"
	"github.com/crossloom/crossloom/transport/rtc/internal/logger"
	"github.com/crossloom/crossloom/transport/rtc/internal/protect"
)

// the bootstrap STUN server used before the SFU advertises its own ICE servers
// via serverHello
const defaultSTUNURL = "stun:stun.rtc.yandex.net:3478"

func (s *Session) Connect(ctx context.Context) error {
	// reconnect reaches here too, and Close cancels no context this path uses
	if s.terminated.Load() {
		return ErrSessionClosed
	}
	s.closed.Store(false)
	s.resetMediaState()

	config := webrtc.Configuration{
		ICEServers:   []webrtc.ICEServer{{URLs: []string{defaultSTUNURL}}},
		SDPSemantics: webrtc.SDPSemanticsUnifiedPlan,
	}

	if err := s.setupPeerConnections(config); err != nil {
		return err
	}

	keepAliveCh, sessionCloseCh := s.resetSession()
	var dcReady chan struct{}
	if s.onData != nil {
		dc, err := s.pubPC().CreateDataChannel("olcrtc", nil)
		if err != nil {
			return fmt.Errorf("create dc: %w", err)
		}
		s.dc.Store(dc)
		dcReady = make(chan struct{})
		s.setupDataChannelHandlers(dc, dcReady, sessionCloseCh)
	}

	if err := s.dialWebSocket(); err != nil {
		return err
	}

	s.setupICEHandlers()
	s.startBackgroundGoroutines(ctx, keepAliveCh)

	if s.onData != nil {
		select {
		case <-dcReady:
			return s.abortIfTerminated()
		case <-time.After(15 * time.Second):
			return ErrDataChannelTimeout
		case <-ctx.Done():
			return fmt.Errorf("connect context cancelled: %w", ctx.Err())
		}
	}

	if err := s.waitForMediaReady(ctx, 20*time.Second); err != nil {
		return err
	}
	return s.abortIfTerminated()
}

// tears down the generation Connect just built when Close ran while it was
// being built
func (s *Session) abortIfTerminated() error {
	if !s.terminated.Load() {
		return nil
	}
	s.closeDataChannel()
	s.closePeerConns()
	s.closeWebSocket()
	return ErrSessionClosed
}

func (s *Session) waitForMediaReady(ctx context.Context, timeout time.Duration) error {
	timer := time.NewTimer(timeout)
	defer timer.Stop()

	select {
	case <-s.subscriberConnCh():
	case <-timer.C:
		return ErrSubscriberMediaTimeout
	case <-ctx.Done():
		return fmt.Errorf("connect context cancelled: %w", ctx.Err())
	}
	return nil
}

func (s *Session) dialWebSocket() error {
	wsDialer := protect.NewWebSocketDialer(wsHandshakeTimeout, s.resolver)
	conn, resp, err := wsDialer.Dial(s.signalingURL(), nil)
	if err != nil {
		return fmt.Errorf("dial ws: %w", err)
	}
	if resp != nil && resp.Body != nil {
		_ = resp.Body.Close()
	}
	s.wsMu.Lock()
	s.ws = conn
	s.wsMu.Unlock()

	conn.SetReadLimit(wsReadLimit)
	conn.SetPongHandler(func(string) error {
		_ = conn.SetReadDeadline(time.Now().Add(wsReadTimeout))
		return nil
	})
	_ = conn.SetReadDeadline(time.Now().Add(wsReadTimeout))
	return nil
}

func (s *Session) startBackgroundGoroutines(ctx context.Context, keepAliveCh chan struct{}) {
	s.goLaunch(func() { s.keepAlive(keepAliveCh) })

	if err := s.sendHello(); err != nil {
		logger.Debugf("goolom: hello: %v", err)
	}

	s.goLaunch(func() { s.handleSignaling(ctx) })
}

func (s *Session) onConnectionStateChange(state webrtc.PeerConnectionState) {
	if !s.closed.Load() && state == webrtc.PeerConnectionStateFailed {
		s.queueReconnect()
	}
}

func (s *Session) onSubscriberConnectionStateChange(state webrtc.PeerConnectionState) {
	logger.Debugf("goolom subscriber state: %s", state.String())
	switch state {
	case webrtc.PeerConnectionStateConnected:
		s.subscriberReady.Store(true)
		s.signalSubscriberConn()
	case webrtc.PeerConnectionStateDisconnected,
		webrtc.PeerConnectionStateFailed,
		webrtc.PeerConnectionStateClosed:
		s.subscriberReady.Store(false)
	case webrtc.PeerConnectionStateUnknown,
		webrtc.PeerConnectionStateNew,
		webrtc.PeerConnectionStateConnecting:
	}
	s.onConnectionStateChange(state)
}

func (s *Session) onPublisherConnectionStateChange(state webrtc.PeerConnectionState) {
	logger.Debugf("goolom publisher state: %s", state.String())
	switch state {
	case webrtc.PeerConnectionStateConnected:
		s.publisherReady.Store(true)
		s.RequestKeyframe()
	case webrtc.PeerConnectionStateDisconnected,
		webrtc.PeerConnectionStateFailed,
		webrtc.PeerConnectionStateClosed:
		s.publisherReady.Store(false)
		// publisher failure triggers a full reconnect so the data VP8 track
		// (carried by the publisher PC) is restored
		logger.Warnf("goolom publisher PC %s - triggering reconnect", state)
		s.queueReconnect()
		return
	case webrtc.PeerConnectionStateUnknown,
		webrtc.PeerConnectionStateNew,
		webrtc.PeerConnectionStateConnecting:
	}
	s.onConnectionStateChange(state)
}

// bounds how long teardown waits for a pion PeerConnection to close
const pcCloseTimeout = 2 * time.Second

// closes the publisher and subscriber PeerConnections without letting a stuck
// TURN deallocation block the caller
func (s *Session) closePeerConns() {
	var wg sync.WaitGroup
	for _, pc := range []*webrtc.PeerConnection{s.pubPC(), s.subPC()} {
		if pc == nil {
			continue
		}
		wg.Add(1)
		go func(pc *webrtc.PeerConnection) {
			defer wg.Done()
			_ = pc.Close()
		}(pc)
	}
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(pcCloseTimeout):
		logger.Warnf("goolom: peer connection close timed out after %s (stuck TURN dealloc?)", pcCloseTimeout)
	}
}

func (s *Session) closeDataChannel() {
	if dc := s.dc.Swap(nil); dc != nil {
		_ = dc.Close()
	}
}

// sends the WebSocket close frame and tears the connection down
func (s *Session) closeWebSocket() {
	s.wsMu.Lock()
	conn := s.ws
	s.ws = nil
	s.wsMu.Unlock()
	if conn == nil {
		return
	}
	_ = conn.WriteControl(ws.CloseMessage,
		ws.FormatCloseMessage(ws.CloseNormalClosure, ""),
		time.Now().Add(time.Second))
	_ = conn.Close()
}

// waits for d or until ctx is cancelled, returning ctx.Err() when the context
// ends first
func sleepCtx(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return fmt.Errorf("goolom sleep canceled: %w", ctx.Err())
	case <-timer.C:
		return nil
	}
}

func (s *Session) Close() error {
	s.terminated.Store(true)
	alreadyClosing := s.closed.Swap(true)
	s.sendQueueClosed.Store(true)

	if !alreadyClosing {
		leaveUID := uuid.New()
		leaveAck := s.registerAckWaiter(leaveUID)
		// 2s matches our jitsi tear-down budget
		if s.sendLeave(leaveUID) {
			_ = s.waitForAck(leaveUID, leaveAck, 2*time.Second)
		} else {
			s.removeAckWaiter(leaveUID)
		}
	}

	s.closeOnce.Do(func() { close(s.closeCh) })
	s.stopSession()

	s.closeDataChannel()
	s.closePeerConns()
	s.closeWebSocket()

	s.stopLaunching()

	done := make(chan struct{})
	go func() {
		s.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
	}
	return nil
}

// monitors the connection lifecycle and reconnects as needed
func (s *Session) WatchConnection(ctx context.Context) {
	s.Watch(ctx, s.closeCh)
}

func (s *Session) reconnect(ctx context.Context) error {
	if s.terminated.Load() {
		return ErrSessionClosed
	}
	logger.Warnf("goolom: full reconnect triggered")
	s.reconnecting.Store(true)
	defer s.reconnecting.Store(false)

	s.sendLeave(uuid.New())
	if err := sleepCtx(ctx, 500*time.Millisecond); err != nil {
		return err
	}
	s.stopSession()

	s.closeDataChannel()
	s.closePeerConns()
	s.closeWebSocket()

	if err := sleepCtx(ctx, 3*time.Second); err != nil {
		return err
	}
	if s.refresh == nil {
		return ErrNoRefresh
	}
	creds, err := s.refresh(ctx)
	if err != nil {
		return fmt.Errorf("reconnect refresh: %w", err)
	}
	s.credMu.Lock()
	engine.ApplyRefreshedCredentials(creds, &s.mediaServerURL, &s.peerID, map[string]*string{
		credentialKeyRoomID:           &s.roomID,
		credentialKeyCredentials:      &s.credentials,
		credentialKeyRoomURL:          &s.roomURL,
		credentialKeyTelemetryReferer: &s.telemetryReferer,
	})
	s.credMu.Unlock()

	if err := s.Connect(ctx); err != nil {
		return err
	}
	s.NotifyReconnect()
	return nil
}

func (s *Session) queueReconnect() {
	s.Request(s.closed.Load(), s.reconnecting.Load())
}

// asks the goolom session to tear down its peer connections and rejoin the room
func (s *Session) Reconnect(reason string) {
	if s.closed.Load() {
		return
	}
	logger.Infof("goolom reconnect requested: %s", reason)
	s.stopSession()
	s.queueReconnect()
}

func (s *Session) stopSession() {
	s.stopTelemetry()
	s.sessionMu.Lock()
	engine.CloseSignal(s.keepAliveCh)
	engine.CloseSignal(s.sessionCloseCh)
	s.sessionMu.Unlock()
}

func (s *Session) resetSession() (chan struct{}, chan struct{}) {
	s.sessionMu.Lock()
	defer s.sessionMu.Unlock()
	s.keepAliveCh = make(chan struct{})
	s.sessionCloseCh = make(chan struct{})
	return s.keepAliveCh, s.sessionCloseCh
}

func (s *Session) resetMediaState() {
	s.subscriberReady.Store(false)
	s.publisherReady.Store(false)
	s.mediaMu.Lock()
	s.subscriberConn = make(chan struct{})
	s.mediaMu.Unlock()
}

func (s *Session) signalEnded(reason string) {
	s.closed.Store(true)
	s.stopTelemetry()
	s.SignalEnded(reason)
}
