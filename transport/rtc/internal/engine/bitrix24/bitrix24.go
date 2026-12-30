// package bitrix24 is the engine for Bitrix24 video conferences
package bitrix24

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net/url"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/crossloom/crossloom/transport/rtc/internal/ws"
	"github.com/pion/interceptor"
	"github.com/pion/webrtc/v4"

	authbx "github.com/crossloom/crossloom/transport/rtc/internal/auth/bitrix24"
	"github.com/crossloom/crossloom/transport/rtc/internal/engine"
	"github.com/crossloom/crossloom/transport/rtc/internal/engine/lkdata"
	"github.com/crossloom/crossloom/transport/rtc/internal/logger"
	"github.com/crossloom/crossloom/transport/rtc/internal/protect"
)

const (
	// how old the credentials New got may be: a media room that is not joined
	// at once is gone
	freshFor       = 10 * time.Second
	dialTimeout    = 15 * time.Second
	joinTimeout    = 30 * time.Second
	pcCloseTimeout = 2 * time.Second
	maxReconnects  = 10
)

var (
	ErrURLRequired      = errors.New("bitrix24: media server URL required")
	ErrRoomDataRequired = errors.New("bitrix24: join data required")
	ErrRoomRequired     = errors.New("bitrix24: room id required")
	ErrRefreshRequired  = errors.New("bitrix24: a credentials refresh is required")
	ErrSessionClosed    = errors.New("bitrix24: session closed")
	ErrNoDataChannel    = errors.New("bitrix24: data channel not ready")
	ErrDestinationEnded = errors.New("bitrix24: destination's session ended")
	ErrJoinTimeout      = errors.New("bitrix24: join timeout")

	errLeft      = errors.New("bitrix24: the server ended the call")
	errSignalEnd = errors.New("bitrix24: signalling socket closed")
	errICEFailed = errors.New("bitrix24: ICE failed")
	errICEClosed = errors.New("bitrix24: peer connection closed by the server")
	errNoSID     = errors.New("bitrix24: join without a participant id")
	errSilent    = errors.New("bitrix24: the server went silent")
	errHostLeft  = errors.New("bitrix24: the host left")
	errAsked     = errors.New("bitrix24: a rejoin was asked for")
)

type Session struct {
	engine.Reconnector
	// lanes is the data half over the live attempt's plane
	lkdata.Lanes

	room, role string
	resolver   protect.Lookup
	pion       engine.PionSession
	refresh    func(ctx context.Context) (engine.Credentials, error)

	// guards what a refresh replaces
	credMu                     sync.RWMutex
	mediaURL, roomData, origin string
	born                       time.Time

	// orders publishing an attempt against Close
	lifecycleMu sync.Mutex
	cur         atomic.Pointer[call]
	seq         atomic.Uint64
	closed      atomic.Bool
	terminated  atomic.Bool
	closeCh     chan struct{}
	closeOnce   sync.Once

	siteMu sync.Mutex
	site   string

	pace pace
	// set when the server replaced this end's live attempt
	replaced atomic.Bool
	// the session's age when the client was last told to say hello
	asked atomic.Int64
	met   atomic.Bool
	// the reconnecting goroutine alone touches these
	gone      int
	lastClass string

	// the attempts whose peer connections may still be closing, guarded by
	// lifecycleMu
	ending []<-chan struct{}

	// seams a test sets before Connect
	now    func() time.Time
	sleep  func(ctx context.Context, d time.Duration) error
	dialer *ws.Dialer
	tune   func(*webrtc.SettingEngine)
	// closes one peer connection of an attempt; nil is pc.Close
	closePeer func(*webrtc.PeerConnection) error
}

var (
	_ engine.Session             = (*Session)(nil)
	_ engine.PeerSession         = (*Session)(nil)
	_ engine.DatagramSession     = (*Session)(nil)
	_ engine.PeerDatagramSession = (*Session)(nil)
	_ engine.PeerReadySession    = (*Session)(nil)
	_ engine.PeerIdentity        = (*Session)(nil)
	_ engine.PeerResetter        = (*Session)(nil)
	_ engine.PeerRetirer         = (*Session)(nil)
)

func New(_ context.Context, cfg engine.Config) (engine.Session, error) {
	switch {
	case cfg.URL == "":
		return nil, ErrURLRequired
	case cfg.Token == "":
		return nil, ErrRoomDataRequired
	case cfg.Extra[authbx.CredentialKeyRoom] == "":
		return nil, ErrRoomRequired
	case cfg.Refresh == nil:
		return nil, ErrRefreshRequired
	}
	resolver := cfg.Resolver
	dialResolver := resolver
	if dialResolver == nil {
		dialResolver = protect.NewResolver(cfg.DNSServer)
	}
	dialer := protect.NewWebSocketDialer(dialTimeout, dialResolver)
	s := &Session{
		room: cfg.Extra[authbx.CredentialKeyRoom], role: cfg.Extra[authbx.CredentialKeyRole],
		resolver: resolver, pion: cfg.Pion(), refresh: cfg.Refresh,
		mediaURL: cfg.URL, roomData: cfg.Token, origin: cfg.Extra[authbx.CredentialKeyOrigin],
		closeCh: make(chan struct{}), born: time.Now(), now: time.Now, dialer: &dialer,
	}
	s.sleep = s.pause
	s.pace.now = func() time.Time { return s.now() }
	s.Init(lkdata.Config{
		Prefix:    "bitrix24",
		ErrClosed: ErrSessionClosed, ErrNoChannel: ErrNoDataChannel, ErrEnded: ErrDestinationEnded,
		Closing:             s.closeCh,
		SubscriberConnected: s.subscriberConnected,
		BySID:               true,
		PeerName:            peerName(s.room),
		OnData:              cfg.OnData, OnDatagram: cfg.OnDatagram,
		OnPeerData: cfg.OnPeerData, OnPeerDatagram: cfg.OnPeerDatagram,
		OnDepart: s.onDepart, OnArrive: s.onArrive,
	}, s.plane, s.closed.Load)
	s.Configure(engine.ReconnectorConfig{
		// the pace counts the failures and ends the session, and reconnect does
		// the waiting
		MaxAttempts:   math.MaxInt,
		CountFailures: true,
		Reconnect:     s.reconnect,
		Backoff:       func(int) time.Duration { return 0 },
		OnError:       s.sayFailed,
	})
	return s, nil
}

func (s *Session) plane() *lkdata.Plane {
	if c := s.cur.Load(); c != nil {
		return c.plane
	}
	return nil
}

func (s *Session) subscriberConnected() bool {
	c := s.cur.Load()
	return c != nil && c.subUp.Load()
}

// the current attempt's number, 0 when there is none
func (s *Session) attempt() uint64 {
	if c := s.cur.Load(); c != nil {
		return c.n
	}
	return 0
}

func (s *Session) Connect(ctx context.Context) error {
	return s.join(ctx, s.now().Sub(s.born) > freshFor)
}

// makes one attempt, on fresh credentials when asked
func (s *Session) tryJoin(ctx context.Context, refresh bool) error {
	if refresh {
		if err := s.refreshCredentials(ctx); err != nil {
			return err
		}
	}
	err := s.attemptOnce(ctx)
	if errors.Is(err, errRoomNotFound) {
		if failed := s.refreshCredentials(ctx); failed != nil {
			return failed
		}
		err = s.attemptOnce(ctx)
	}
	return s.withhold(err)
}

func (s *Session) refreshCredentials(ctx context.Context) error {
	// the provider may wait here for a host: Close ends that wait
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	go func() {
		select {
		case <-s.closeCh:
			cancel()
		case <-ctx.Done():
		}
	}()
	creds, err := s.refresh(ctx)
	if err != nil {
		return s.withhold(fmt.Errorf("bitrix24: refresh: %w", err))
	}
	s.credMu.Lock()
	defer s.credMu.Unlock()
	engine.ApplyRefreshedCredentials(creds, &s.mediaURL, &s.roomData,
		map[string]*string{authbx.CredentialKeyOrigin: &s.origin})
	return nil
}

func (s *Session) credentials() (string, string, string) {
	s.credMu.RLock()
	defer s.credMu.RUnlock()
	return s.mediaURL, s.roomData, s.origin
}

// takes the conference and the join data out of an error's text
func (s *Session) withhold(err error) error {
	if err == nil {
		return nil
	}
	mediaURL, roomData, _ := s.credentials()
	portal, alias, _ := strings.Cut(s.room, "/")
	label, _, _ := strings.Cut(portal, ".")
	secrets := []string{roomData, s.room, portal, label, alias}
	if u, bad := url.Parse(mediaURL); bad == nil {
		secrets = append(secrets, u.Hostname())
	}
	return authbx.Withhold(err, secrets...)
}

func (s *Session) newAPI(mask func(string) string) (*webrtc.API, error) {
	apply, err := engine.NewPionSettings(s.pion.Options(engine.PionSettingsOptions{
		Resolver:         s.resolver,
		LoggerFactory:    logger.NewMaskedPionLoggerFactory(mask),
		IPv4Only:         true,
		ProxyDialer:      true,
		DisableMulticast: true,
	}))
	if err != nil {
		return nil, err
	}
	settings := webrtc.SettingEngine{}
	if apply != nil {
		apply(&settings)
	}
	if s.tune != nil {
		s.tune(&settings)
	}
	media := &webrtc.MediaEngine{}
	if err := media.RegisterDefaultCodecs(); err != nil {
		return nil, fmt.Errorf("bitrix24: register codecs: %w", err)
	}
	registry := &interceptor.Registry{}
	if err := webrtc.RegisterDefaultInterceptorsWithOptions(
		media, registry, engine.DefaultInterceptorOptions()...,
	); err != nil {
		return nil, fmt.Errorf("bitrix24: register interceptors: %w", err)
	}
	return webrtc.NewAPI(webrtc.WithSettingEngine(settings), webrtc.WithMediaEngine(media),
		webrtc.WithInterceptorRegistry(registry)), nil
}

// makes c the live attempt unless the session is over
func (s *Session) publish(c *call) bool {
	s.lifecycleMu.Lock()
	if s.terminated.Load() {
		s.lifecycleMu.Unlock()
		return false
	}
	replaced := s.cur.Swap(c)
	s.lifecycleMu.Unlock()
	if replaced != nil {
		s.retire(replaced)
	}
	return true
}

// ends an attempt without waiting for its peer connections, which Close still
// does
func (s *Session) retire(c *call) {
	gone := c.teardown()
	s.lifecycleMu.Lock()
	defer s.lifecycleMu.Unlock()
	s.ending = append(slices.DeleteFunc(s.ending, closedAlready), gone)
}

func closedAlready(ch <-chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

func (s *Session) abandon(c *call) {
	s.retire(c)
	s.cur.CompareAndSwap(c, nil)
}

func (s *Session) attemptOnce(ctx context.Context) error {
	mediaURL, roomData, origin := s.credentials()
	c := newCall(s.seq.Add(1), mediaURL, s.NewPlane())
	if s.closePeer != nil {
		c.closePeer = s.closePeer
	}
	c.hide(roomData)
	if u, bad := url.Parse(mediaURL); bad == nil {
		c.hide(u.Hostname())
	}
	api, err := s.newAPI(c.mask)
	if err != nil {
		return err
	}
	c.api = api
	if !s.publish(c) {
		return ErrSessionClosed
	}
	if err := s.open(ctx, c, roomData, origin); err != nil {
		s.abandon(c)
		return err
	}
	if s.terminated.Load() {
		s.abandon(c)
		return ErrSessionClosed
	}
	return nil
}

// dials the attempt's socket and waits for both peer connections
func (s *Session) open(ctx context.Context, c *call, roomData, origin string) error {
	addr, err := signalURL(c.mediaURL, roomData)
	if err != nil {
		return err
	}
	sig, err := dialSignal(ctx, s.dialer, addr, signalHeader(origin))
	if err != nil {
		return err
	}
	if !c.setSignal(sig) {
		return ErrSessionClosed
	}
	go func() {
		sig.run(func(f serverFrame) { s.onFrame(c, f) })
		s.lost(c, lostSocket, errSignalEnd)
	}()
	timer := time.NewTimer(joinTimeout)
	defer timer.Stop()
	select {
	case <-c.ready:
		s.asked.Store(s.age())
		return c.goLive()
	case <-c.failed:
		return c.failure()
	case <-c.done():
		return ErrSessionClosed
	case <-timer.C:
		return ErrJoinTimeout
	case <-ctx.Done():
		return fmt.Errorf("bitrix24: connect cancelled: %w", ctx.Err())
	}
}

func (s *Session) Close() error {
	s.lifecycleMu.Lock()
	s.terminated.Store(true)
	s.closed.Store(true)
	c := s.cur.Swap(nil)
	s.lifecycleMu.Unlock()
	s.closeOnce.Do(func() { close(s.closeCh) })
	if c != nil {
		s.retire(c)
	}
	s.lifecycleMu.Lock()
	ending := slices.Clone(s.ending)
	s.lifecycleMu.Unlock()
	for _, gone := range ending {
		<-gone
	}
	return nil
}

// services rejoin requests until ctx ends or the session closes
func (s *Session) WatchConnection(ctx context.Context) {
	s.Watch(ctx, s.closeCh)
}

func (s *Session) Reconnect(reason string) {
	if s.closed.Load() {
		return
	}
	logger.Infof("bitrix24: reconnect requested: %s", authbx.MaskText(reason))
	// the attempt is marked first, or the rejoin would find it healthy
	if c := s.cur.Load(); c != nil && c.joined() {
		c.fail(errAsked)
	}
	s.Request(s.closed.Load(), false)
}

// tears the attempt down and joins again on fresh credentials
func (s *Session) reconnect(ctx context.Context) error {
	if s.closed.Load() {
		return ErrSessionClosed
	}
	c := s.cur.Load()
	if c != nil && c.healthy() {
		return nil
	}
	short := s.pace.begin()
	// a guest that lost its host waits for the host's return, not for a pace
	if c != nil && s.role == authbx.RoleGuest && errors.Is(c.failure(), errHostLeft) {
		short = false
	}
	if c != nil {
		s.abandon(c) // retired while a Close still finds it, so that it waits
	}
	if replaced := s.replaced.Swap(false); replaced || short {
		if err := s.backOff(ctx); err != nil {
			return err
		}
	}
	if err := s.join(ctx, true); err != nil {
		return s.failed(ctx, err)
	}
	s.gone, s.lastClass = 0, ""
	s.NotifyReconnect()
	return nil
}

// what follows a rejoin that did not work
func (s *Session) failed(ctx context.Context, err error) error {
	if s.role == authbx.RoleGuest && errors.Is(err, authbx.ErrConferenceGone) {
		s.gone++
	} else {
		s.gone = 0
	}
	if s.gone > 1 {
		s.signalEnded("conference gone")
		return err
	}
	if stopped := s.backOff(ctx); stopped != nil {
		logger.Debugf("bitrix24: rejoin wait ended: %v", stopped)
	}
	return err
}

// counts one failure against the pace and waits it out, or ends the session
// when more than maxReconnects have come without a join that held
func (s *Session) backOff(ctx context.Context) error {
	wait := s.pace.wait(0)
	if s.pace.count() > maxReconnects {
		s.signalEnded("reconnect limit reached")
		return ErrSessionClosed
	}
	return s.sleep(ctx, wait)
}

// the kinds of failure a log tells apart
var failureClasses = []error{
	authbx.ErrConferenceGone, authbx.ErrNoHost, authbx.ErrPairRefused, authbx.ErrUnreachable,
	ErrJoinTimeout, errRoomNotFound,
}

// logs a failed rejoin where an operator sees it when its kind is new, and at
// Debug while it repeats
func (s *Session) sayFailed(err error) {
	if s.closed.Load() {
		return
	}
	class := err.Error()
	for _, known := range failureClasses {
		if errors.Is(err, known) {
			class = known.Error()
		}
	}
	if class == s.lastClass {
		logger.Debugf("bitrix24: rejoin failed: %v", err)
		return
	}
	s.lastClass = class
	logger.Warnf("bitrix24: rejoin failed: %v", err)
}

// ends the session for good: the rejoins ran out
func (s *Session) signalEnded(reason string) {
	logger.Warnf("bitrix24: session ended: %s", reason)
	_ = s.Close()
	s.SignalEnded(reason)
}
