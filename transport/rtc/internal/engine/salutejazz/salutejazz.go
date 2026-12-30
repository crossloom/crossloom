// package salutejazz implements an engine.Session over the SaluteJazz
// connector, the signaling endpoint of the Sber video service
package salutejazz

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/crossloom/crossloom/transport/rtc/internal/ws"
	"github.com/pion/webrtc/v4"

	"github.com/crossloom/crossloom/transport/rtc/internal/engine"
	"github.com/crossloom/crossloom/transport/rtc/internal/engine/lkdata"
	"github.com/crossloom/crossloom/transport/rtc/internal/logger"
	"github.com/crossloom/crossloom/transport/rtc/internal/protect"
	"github.com/crossloom/crossloom/transport/rtc/internal/relaywin"
)

const (
	// the envelope events this engine speaks
	eventJoin         = "join"
	eventJoinResponse = "join-response"
	eventMediaIn      = "media-in"
	eventMediaOut     = "media-out"
	eventError        = "error"
	// what the connector tells the rest of the room when a participant is gone,
	// about one ping timeout after its socket died
	eventParticipantLeft = "participant-left"

	// the LiveKit signal methods a media payload carries
	methodConfig = "rtc:config"
	methodOffer  = "rtc:offer"
	methodAnswer = "rtc:answer"
	methodICE    = "rtc:ice"
	methodPing   = "rtc:ping"
	methodPong   = "rtc:pong"
	// carries the state of the room at the moment this participant joined, and
	// with it the only list of who was already here
	methodJoin = "rtc:join"
	// carries a roster update: who else is here, and under which identity a
	// data packet reaches them
	methodParticipants = "rtc:participants:update"

	// which peer connection a description or a candidate belongs to
	targetSubscriber = "SUBSCRIBER"
	targetPublisher  = "PUBLISHER"

	// the two description types a session description carries
	sdpTypeOffer  = "offer"
	sdpTypeAnswer = "answer"

	// the Extra key the auth provider puts the room code under
	credentialKeyRoomID = "roomID"

	// the one error code that says a room is gone without naming what is gone
	codeNotFound = "NOT_FOUND"

	// and webUserAgent are what the official web client sends on the connector
	// handshake
	webOrigin    = "https://salutejazz.ru"
	webUserAgent = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 " +
		"(KHTML, like Gecko) Chrome/145.0.0.0 Safari/537.36"

	wsHandshakeTimeout = 15 * time.Second
	wsWriteTimeout     = 15 * time.Second
	// five ping intervals: the SFU answers every ping, so a connector that says
	// nothing for that long is gone
	wsReadTimeout = 25 * time.Second
	// caps one signaling frame. gorilla reads without a limit by default
	wsReadLimit = 8 << 20

	// the cadence the web client pings at, and pongTimeout is what rtc:join
	// announces as the server's own ping timeout
	pingInterval = 5 * time.Second
	pongTimeout  = 15 * time.Second

	// bounds the wait for the SFU's answer to our publisher offer
	answerTimeout = 20 * time.Second
	// bounds a whole join: socket, join-response, both peer connections and the
	// publisher channels
	joinTimeout = 30 * time.Second
	// bounds teardown of a peer connection
	pcCloseTimeout = 2 * time.Second

	maxReconnects = 10
)

var (
	ErrURLRequired      = errors.New("salutejazz connector URL required")
	ErrRoomIDRequired   = errors.New("salutejazz room code required")
	ErrPasswordRequired = errors.New("salutejazz room password required")
	ErrWebSocketClosed  = errors.New("salutejazz signaling websocket closed")
	ErrSessionClosed    = errors.New("salutejazz session closed")
	ErrJoinTimeout      = errors.New("salutejazz join timeout")
	ErrPongTimeout      = errors.New("salutejazz ping was not answered")
	ErrNoAnswer         = errors.New("salutejazz publisher offer was not answered")
	ErrNoDescription    = errors.New("salutejazz description missing")
	ErrNoDataChannel    = errors.New("salutejazz data channel not ready")
	ErrDestinationEnded = errors.New("salutejazz destination's session ended while the send was held")
)

// one connection attempt: the peer connections, their channels, the ICE state
// and the signals that drive the handshake
type generation struct {
	api *webrtc.API

	done     chan struct{}
	subReady chan struct{}
	pubReady chan struct{}
	answer   chan string

	// makes teardown idempotent
	closeOnce sync.Once

	// owns ws: it serialises the writes (gorilla allows a single concurrent
	// writer) and guards the pointer
	wsMu sync.Mutex
	ws   *ws.Conn

	// the attempt's data half: its channels, its roster, its relay windows and
	// this participant's id. done is the signal the plane ends on (setPlane)
	plane *lkdata.Plane

	// the LiveKit room name behind the room code
	group atomic.Pointer[string]

	// the requestId this attempt's join went out under
	joinReqID atomic.Pointer[string]

	subPC, pubPC atomic.Pointer[webrtc.PeerConnection]

	subConnected atomic.Bool
	pubConnected atomic.Bool

	// owns the ICE state: the advertised servers
	iceMu   sync.Mutex
	servers []webrtc.ICEServer
	pending map[string][]webrtc.ICECandidateInit

	// serialises publishing a peer connection against taking both of them away,
	// the same discipline wsMu gives the socket
	pcMu sync.Mutex

	// owns pongWaiters, one per ping this attempt has in flight, and rtt is the
	// round trip it last measured
	pongMu      sync.Mutex
	pongWaiters map[int64]chan struct{}
	rtt         atomic.Int64
}

func newGeneration(api *webrtc.API) *generation {
	g := &generation{
		api:         api,
		subReady:    make(chan struct{}),
		pubReady:    make(chan struct{}),
		answer:      make(chan string, 1),
		pending:     make(map[string][]webrtc.ICECandidateInit),
		pongWaiters: make(map[int64]chan struct{}),
	}
	g.setPlane(lkdata.NewPlane(lkdata.DefaultRelayTiming()))
	return g
}

func (g *generation) setPlane(p *lkdata.Plane) {
	g.plane, g.done = p, p.Signal()
}

// hands a freshly built peer connection to the generation
func (g *generation) publishPC(target string, pc *webrtc.PeerConnection) bool {
	g.pcMu.Lock()
	gone := g.isDone()
	if !gone {
		if target == targetPublisher {
			g.pubPC.Store(pc)
		} else {
			g.subPC.Store(pc)
		}
	}
	g.pcMu.Unlock()
	if gone {
		_ = pc.Close()
		return false
	}
	return true
}

// removes both peer connections from the generation, so exactly one caller ever
// closes them
func (g *generation) takePCs() []*webrtc.PeerConnection {
	g.pcMu.Lock()
	defer g.pcMu.Unlock()
	return []*webrtc.PeerConnection{g.subPC.Swap(nil), g.pubPC.Swap(nil)}
}

// reports whether this generation has been torn down
func (g *generation) isDone() bool {
	select {
	case <-g.done:
		return true
	default:
		return false
	}
}

func (g *generation) groupID() string { return loadString(&g.group) }

func (g *generation) joinRequestID() string { return loadString(&g.joinReqID) }

func (g *generation) remoteIdentities() []string { return g.plane.RemoteIdentities() }

func (g *generation) applyParticipants(list []participant) { g.plane.ApplyParticipants(list) }

type Session struct {
	engine.Reconnector
	// lanes is the data half: the two lanes, the peer binding and the relay
	// window, over the live attempt's plane
	lkdata.Lanes

	name     string
	resolver protect.Lookup
	pion     engine.PionSession
	refresh  func(ctx context.Context) (engine.Credentials, error)

	// guards the credentials a reconnect replaces under a live session
	credMu       sync.RWMutex
	connectorURL string
	room         string
	pass         string

	cur atomic.Pointer[generation]

	// and pingInterval are the two paces a test shortens: how long a join may
	// take, and how often the keepalive fires
	joinTimeout  time.Duration
	pingInterval time.Duration

	// held across the two steps that decide who owns a connection attempt
	lifecycleMu sync.Mutex

	closeCh      chan struct{}
	closeOnce    sync.Once
	closed       atomic.Bool
	terminated   atomic.Bool
	reconnecting atomic.Bool
	// latches the one verdict the caller is told about
	ended atomic.Bool

	goMu     sync.Mutex
	goClosed bool
	wg       sync.WaitGroup

	// observes the frames that drive the join handshake: join-response,
	// rtc:config and rtc:offer, in that order
	onJoinPayload func(event string)

	// runs in the instant before a connection attempt is published on the
	// session
	beforePublish func()

	// paces the relay window of every attempt this session makes
	relayTiming relaywin.Timing
}

func New(_ context.Context, cfg engine.Config) (engine.Session, error) {
	if cfg.URL == "" {
		return nil, ErrURLRequired
	}
	if cfg.Token == "" {
		return nil, ErrPasswordRequired
	}
	room := cfg.Extra[credentialKeyRoomID]
	if room == "" {
		return nil, ErrRoomIDRequired
	}

	s := &Session{
		name:         cfg.Name,
		resolver:     cfg.Resolver,
		pion:         cfg.Pion(),
		refresh:      cfg.Refresh,
		connectorURL: cfg.URL,
		room:         room,
		pass:         cfg.Token,
		joinTimeout:  joinTimeout,
		pingInterval: pingInterval,
		relayTiming:  lkdata.DefaultRelayTiming(),
		closeCh:      make(chan struct{}),
	}
	s.initLanes(cfg)
	s.Configure(engine.ReconnectorConfig{
		MaxAttempts: maxReconnects,
		Reconnect:   s.reconnect,
		OnError: func(err error) {
			logger.Debugf("salutejazz: reconnect failed: %v", err)
		},
		OnLimit:     s.signalEnded,
		LimitReason: "reconnect limit reached",
	})
	return s, nil
}

// joins the room and negotiates both peer connections
func (s *Session) Connect(ctx context.Context) error {
	api, err := newWebRTCAPI(s.resolver, s.pion)
	if err != nil {
		return err
	}
	gen := newGeneration(api)
	gen.setPlane(lkdata.NewPlane(s.relayTiming))
	if s.beforePublish != nil {
		s.beforePublish()
	}
	if !s.publishGeneration(gen) {
		return ErrSessionClosed
	}

	conn, err := s.dialWebSocket(gen)
	if err != nil {
		s.abandon(gen)
		return err
	}
	s.goLaunch(func() { s.readLoop(gen, conn) })
	s.goLaunch(func() { s.pingLoop(gen) })
	s.goLaunch(func() { s.negotiate(gen) })

	if err := s.sendJoin(gen); err != nil {
		s.abandon(gen)
		return err
	}
	if err := s.awaitLanes(ctx, gen); err != nil {
		s.abandon(gen)
		return err
	}
	return s.abortIfTerminated(gen)
}

// makes gen the session's live connection attempt, unless the session has been
// closed
func (s *Session) publishGeneration(gen *generation) bool {
	s.lifecycleMu.Lock()
	if s.terminated.Load() || s.ended.Load() {
		s.lifecycleMu.Unlock()
		return false
	}
	s.closed.Store(false)
	replaced := s.cur.Swap(gen)
	s.lifecycleMu.Unlock()

	// outside the lock: a teardown waits on pion closing two peer connections,
	// and Close takes this lock to end the session
	if replaced != nil && replaced != gen {
		s.teardown(replaced)
	}
	return true
}

// ends a connection attempt Connect is giving up on and takes it off the
// session
func (s *Session) abandon(gen *generation) {
	s.teardown(gen)
	s.cur.CompareAndSwap(gen, nil)
}

// waits for the publisher channel that carries the byte stream
func (s *Session) awaitLanes(ctx context.Context, gen *generation) error {
	timer := time.NewTimer(s.joinTimeout)
	defer timer.Stop()
	select {
	case <-gen.pubReady:
		return nil
	case <-gen.done:
		return ErrSessionClosed
	case <-timer.C:
		return ErrJoinTimeout
	case <-ctx.Done():
		return fmt.Errorf("salutejazz connect cancelled: %w", ctx.Err())
	}
}

// tears down the generation Connect just built when Close ran while it was
// being built
func (s *Session) abortIfTerminated(gen *generation) error {
	if !s.terminated.Load() {
		return nil
	}
	s.abandon(gen)
	return ErrSessionClosed
}

func (s *Session) Close() error {
	gen := s.terminate()
	s.closeOnce.Do(func() { close(s.closeCh) })

	if gen != nil {
		s.teardown(gen)
	}
	s.stopLaunching()

	done := make(chan struct{})
	go func() {
		s.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(pcCloseTimeout):
	}
	return nil
}

// marks the session gone for good and takes the live connection attempt away,
// under the lock Connect publishes an attempt with
func (s *Session) terminate() *generation {
	s.lifecycleMu.Lock()
	defer s.lifecycleMu.Unlock()
	s.terminated.Store(true)
	s.closed.Store(true)
	return s.cur.Swap(nil)
}

// ends one generation: its goroutines stop, the socket it dialled is closed and
// both peer connections are released
func (s *Session) teardown(gen *generation) {
	gen.closeOnce.Do(func() {
		gen.plane.End()
		gen.closeSocket()
		closePeerConnections(gen)
	})
}

// closes both peer connections without letting a stuck TURN deallocation block
// the caller
func closePeerConnections(gen *generation) {
	var wg sync.WaitGroup
	for _, pc := range gen.takePCs() {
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
		logger.Warnf("salutejazz: peer connection close timed out after %s", pcCloseTimeout)
	}
}

// services reconnect requests until ctx ends or the session closes
func (s *Session) WatchConnection(ctx context.Context) {
	s.Watch(ctx, s.closeCh)
}

func (s *Session) Reconnect(reason string) {
	if s.closed.Load() {
		return
	}
	logger.Infof("salutejazz: reconnect requested: %s", reason)
	s.queueReconnect()
}

// tears the current attempt down and joins again
func (s *Session) reconnect(ctx context.Context) error {
	// a session that has ended is not reconnected
	if s.terminated.Load() || s.closed.Load() {
		return ErrSessionClosed
	}
	s.reconnecting.Store(true)
	defer s.reconnecting.Store(false)

	if gen := s.cur.Swap(nil); gen != nil {
		s.teardown(gen)
	}
	if err := s.refreshCredentials(ctx); err != nil {
		return err
	}
	if err := s.Connect(ctx); err != nil {
		return err
	}
	s.NotifyReconnect()
	return nil
}

// asks the caller for the room credentials again, before a rejoin
func (s *Session) refreshCredentials(ctx context.Context) error {
	if s.refresh == nil {
		return nil
	}
	creds, err := s.refresh(ctx)
	if err != nil {
		return fmt.Errorf("salutejazz reconnect refresh: %w", err)
	}
	s.credMu.Lock()
	defer s.credMu.Unlock()
	engine.ApplyRefreshedCredentials(creds, &s.connectorURL, &s.pass,
		map[string]*string{credentialKeyRoomID: &s.room})
	return nil
}

func (s *Session) queueReconnect() engine.ReconnectRequest {
	return s.Request(s.closed.Load(), s.reconnecting.Load())
}

// asks for a rejoin on behalf of one connection attempt
func (s *Session) reconnectAttempt(gen *generation) {
	if s.closed.Load() || gen.isDone() {
		return
	}
	s.queueReconnect()
}

func (s *Session) signalEnded(reason string) {
	if s.ended.Swap(true) {
		return
	}
	s.closed.Store(true)
	s.Drain()
	s.closeOnce.Do(func() { close(s.closeCh) })
	logger.Warnf("salutejazz: session ended: %s", reason)
	s.SignalEnded(reason)
}

// ends the session on a verdict one connection attempt reached, and takes that
// attempt down with it
func (s *Session) endAttempt(gen *generation, reason string) {
	if gen != s.current() {
		s.teardown(gen)
		return
	}
	s.signalEnded(reason)
	s.abandon(gen)
}

// reports whether an error code says the room this session joined is not there
// any more
func roomIsGone(code string) bool {
	if code == codeNotFound {
		return true
	}
	for _, prefix := range []string{"ROOM_", "MEETING_"} {
		if rest, found := strings.CutPrefix(code, prefix); found && isGoneState(rest) {
			return true
		}
	}
	return false
}

// the tail of a ROOM_/MEETING_ code that says the room is over rather than
// merely unhappy
func isGoneState(state string) bool {
	switch state {
	case codeNotFound, "CLOSED", "ENDED", "FINISHED", "DELETED", "EXPIRED":
		return true
	default:
		return false
	}
}

// the reason a verdict is reported to the caller under
func endedReason(what, code string) string {
	if code == "" {
		code = "no code"
	}
	return "salutejazz: " + what + " (" + code + ")"
}

func (s *Session) current() *generation { return s.cur.Load() }

func (s *Session) subscriberConnected() bool {
	gen := s.current()
	return gen != nil && gen.subConnected.Load()
}

func (s *Session) roomID() string {
	s.credMu.RLock()
	defer s.credMu.RUnlock()
	return s.room
}

func (s *Session) password() string {
	s.credMu.RLock()
	defer s.credMu.RUnlock()
	return s.pass
}

func (s *Session) signalingURL() string {
	s.credMu.RLock()
	defer s.credMu.RUnlock()
	return s.connectorURL
}

func loadString(p *atomic.Pointer[string]) string {
	if v := p.Load(); v != nil {
		return *v
	}
	return ""
}

func storeString(p *atomic.Pointer[string], value string) {
	p.Store(&value)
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
