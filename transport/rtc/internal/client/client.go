// package client is one participant of a room that opens streams and udp flows
// to the server there
package client

import (
	"context"
	"crypto/ed25519"
	"errors"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/crossloom/crossloom/transport/internal/pool"

	"github.com/crossloom/crossloom/transport/rtc/internal/control"
	"github.com/crossloom/crossloom/transport/rtc/internal/crypto"
	"github.com/crossloom/crossloom/transport/rtc/internal/mux"
	"github.com/crossloom/crossloom/transport/rtc/internal/muxconn"
	"github.com/crossloom/crossloom/transport/rtc/internal/transport"
	"github.com/crossloom/crossloom/transport/rtc/internal/tunnelcore"
)

// why the session is made again
const (
	reconnectProvider  = "provider"
	reconnectLiveness  = "liveness"
	reconnectFallback  = "liveness-fallback"
	reconnectHandshake = "handshake"  // the new connection did not answer
	reconnectPeerClose = "peer-close" // the server ended the session
)

const (
	defaultLivenessFallback = 30 * time.Second

	// the pause between rounds of handshakes doubles with each that fails, up
	// to maxRecoveryPause. the backoff bounds the shift
	maxRecoveryPause   = 5 * time.Minute
	maxRecoveryBackoff = 8

	defaultShutdownGrace = 2 * time.Second
)

var ErrNotReady = errors.New("no session with the server")

type Config struct {
	tunnelcore.LinkConfig
	Transport string
	KeyHex    string
	// the public key of the server in hex. without it whoever has the room key
	// is taken for the server
	ServerKey string
	DeviceID  string
	Liveness  control.Config
	// ends the use for new streams after this time, 0 never
	MaxAge time.Duration
	// how long a stream waits while the session is made again, 0 forever
	ReadyTimeout time.Duration
	// forgets flows idle for so long, 0 never
	UDPTimeout time.Duration
}

type Client struct {
	ln   transport.Transport
	keys *crypto.KeySet
	// a welcome that does not prove this key is not taken
	serverKey ed25519.PublicKey
	// keys of the last session. the next join says farewell under them; guarded
	// by reconnectMu
	previous    *crypto.KeySet
	pair        *tunnelcore.SessionPair
	conn        *muxconn.Conn
	controlConn *muxconn.Conn
	session     *mux.Session
	controlSess *mux.Session
	controlStrm *mux.Stream
	controlStop context.CancelFunc
	// tells the server that we leave, once
	controlNotify func()
	sessMu        sync.RWMutex
	reconnectMu   sync.Mutex

	controlLastPong  atomic.Value // time.Time
	deviceID         string
	sessionID        string
	sessionReady     chan struct{}
	wg               sync.WaitGroup
	livenessFallback time.Duration
	shutdownGrace    time.Duration

	recovery recovery
	// zero for the defaults
	handshakeTimeout time.Duration
	retryDelay       time.Duration
	failedRounds     atomic.Int32 // since the last session
	lastErr          atomic.Pointer[error]

	udpMu        sync.Mutex
	udpFlows     map[uint64]clientUDPFlow
	udpFlowIndex map[clientUDPFlowKey]uint64

	readyTimeout time.Duration
	maxAge       time.Duration
	joined       time.Time
	cancel       context.CancelFunc
	done         <-chan struct{}
	down         chan struct{}
}

// returns when the server has answered. ctx bounds only this
func Join(ctx context.Context, cfg Config) (*Client, error) {
	keys, err := tunnelcore.SetupKeySet(cfg.KeyHex, crypto.Client)
	if err != nil {
		return nil, err
	}
	var serverKey ed25519.PublicKey
	if cfg.ServerKey != "" {
		if serverKey, err = crypto.ParseServerKey(cfg.ServerKey); err != nil {
			return nil, err
		}
	}
	run, cancel := context.WithCancel(context.Background())
	c := &Client{
		keys: keys, serverKey: serverKey, deviceID: cfg.DeviceID,
		sessionReady: make(chan struct{}),
		udpFlows:     make(map[uint64]clientUDPFlow), udpFlowIndex: make(map[clientUDPFlowKey]uint64),
		readyTimeout: cfg.ReadyTimeout, maxAge: cfg.MaxAge, joined: time.Now(),
		cancel: cancel, done: run.Done(), down: make(chan struct{}),
	}
	stop := context.AfterFunc(ctx, cancel)
	err = c.bringUpLink(run, cfg, cancel)
	if !stop() {
		err = errors.Join(ctx.Err(), err)
	}
	if err != nil {
		cancel()
		c.shutdown()
		return nil, err
	}
	if cfg.UDPTimeout > 0 {
		c.goTracked(func() { c.sweepUDPFlows(run, cfg.UDPTimeout) })
	}
	go func() {
		<-run.Done()
		c.shutdown()
		close(c.down)
	}()
	return c, nil
}

// closed when the client has left the room
func (c *Client) Done() <-chan struct{} { return c.done }

func (c *Client) Close() error {
	c.cancel()
	<-c.down
	return nil
}

// opens a stream. while the session is made again it waits for that
func (c *Client) Open(ctx context.Context) (pool.Stream, error) {
	if c.maxAge > 0 && time.Since(c.joined) > c.maxAge {
		return nil, pool.ErrRetired
	}
	s, err := c.openStream(ctx)
	if err != nil {
		return nil, err
	}
	return tunnelcore.NewStream(s), nil
}

func (c *Client) openStream(ctx context.Context) (*mux.Stream, error) {
	if c.readyTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, c.readyTimeout)
		defer cancel()
	}
	for {
		session, err := c.ready(ctx)
		if err != nil {
			return nil, err
		}
		s, err := openOn(ctx, session)
		// the session broke meanwhile: there will be another
		if err != nil && ctx.Err() == nil && session.IsClosed() {
			continue
		}
		return s, err
	}
}

func (c *Client) ready(ctx context.Context) (*mux.Session, error) {
	for {
		session, id, changed := c.sessionSnapshot()
		if session != nil && !session.IsClosed() && id != "" {
			return session, nil
		}
		// a broken session is still there until the liveness loop drops it
		poll := time.NewTimer(100 * time.Millisecond)
		select {
		case <-ctx.Done():
			poll.Stop()
			err := ErrNotReady
			if last := c.lastErr.Load(); last != nil {
				err = *last
			}
			return nil, fmt.Errorf("%w: %w", ctx.Err(), err)
		case <-c.done:
			poll.Stop()
			return nil, net.ErrClosed
		case <-changed:
		case <-poll.C:
		}
		poll.Stop()
	}
}

// opening blocks while the link takes nothing
func openOn(ctx context.Context, session *mux.Session) (*mux.Stream, error) {
	type result struct {
		s   *mux.Stream
		err error
	}
	opened := make(chan result, 1)
	go func() {
		s, err := session.OpenStream()
		opened <- result{s, err}
	}()
	select {
	case r := <-opened:
		return r.s, r.err
	case <-ctx.Done():
		go func() {
			if r := <-opened; r.s != nil {
				_ = r.s.Close()
			}
		}()
		return nil, ctx.Err()
	}
}

func (c *Client) goTracked(fn func()) { c.wg.Go(fn) }
