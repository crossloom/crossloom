// package server is the participant of a room that serves the others
package server

import (
	"context"
	"crypto/ed25519"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/crossloom/crossloom/transport/rtc/internal/control"
	"github.com/crossloom/crossloom/transport/rtc/internal/crypto"
	"github.com/crossloom/crossloom/transport/rtc/internal/handshake"
	"github.com/crossloom/crossloom/transport/rtc/internal/logger"
	"github.com/crossloom/crossloom/transport/rtc/internal/mux"
	"github.com/crossloom/crossloom/transport/rtc/internal/muxconn"
	"github.com/crossloom/crossloom/transport/rtc/internal/transport"
	"github.com/crossloom/crossloom/transport/rtc/internal/tunnelcore"
)

type Config struct {
	tunnelcore.LinkConfig
	Transport string
	// in hex. the one that opens the first record of a peer is its key
	Keys []string
	// replaces them. sessions of keys that are gone end, the others do not
	// notice
	Reload <-chan []string
	// signs the welcomes, may be nil
	Identity ed25519.PrivateKey
	Liveness control.Config
	// ends flows idle for so long, 0 never
	UDPTimeout time.Duration
	// both get the key of the client as it is in Keys and own what comes with
	// it
	OnStream func(key string, s *tunnelcore.Stream)
	OnFlow   func(key string, f *Flow)
}

type Server struct {
	baseCtx context.Context
	ln      transport.Transport
	// set if the service tells its participants apart. every client has a
	// session of its own then
	peerLn   transport.PeerTransport
	ring     *muxconn.RingSource
	identity ed25519.PrivateKey
	reloadMu sync.Mutex

	// the only session without peerLn
	group       *muxconn.PinGroup
	pair        *tunnelcore.SessionPair
	conn        *muxconn.Conn
	controlConn *muxconn.Conn
	session     *mux.Session
	controlSess *mux.Session
	controlStrm *mux.Stream
	controlStop context.CancelFunc
	sessionID   string
	sessMu      sync.RWMutex

	peerSessions map[string]*peerSession
	// sessions that ended and the transport has not heard of yet
	retiring      map[string]*peerSession
	peerLimitWarn atomic.Int64
	peersMu       sync.Mutex
	peerStats     map[string]peerStat
	reinstallMu   sync.Mutex
	wg            sync.WaitGroup
	authHook      handshake.AuthFunc

	onStream func(string, *tunnelcore.Stream)
	onFlow   func(string, *Flow)
	udpMu    sync.Mutex
	udpFlows map[serverUDPKey]*Flow

	liveness control.Config
	state    stateGate
	done     chan struct{}
	doneOnce sync.Once
}

// serves until ctx ends or the room does
func Run(ctx context.Context, cfg Config) error {
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	ring, err := crypto.NewKeyRing(cfg.Keys, crypto.Server)
	if err != nil {
		return fmt.Errorf("keys: %w", err)
	}
	s := &Server{
		identity: cfg.Identity, ring: muxconn.NewRingSource(ring), authHook: defaultAuthHook,
		onStream: cfg.OnStream, onFlow: cfg.OnFlow, udpFlows: make(map[serverUDPKey]*Flow),
		liveness:     cfg.Liveness,
		peerSessions: make(map[string]*peerSession), peerStats: make(map[string]peerStat),
		done: make(chan struct{}),
	}
	defer func() {
		cancel()
		s.shutdown()
		s.wg.Wait()
	}()
	if cfg.Reload != nil {
		s.goTracked(func() {
			for {
				select {
				case <-runCtx.Done():
					return
				case keys := <-cfg.Reload:
					if _, err := s.reloadKeys(runCtx, keys); err != nil {
						logger.Errorf("the old keys stay: %v", err)
					}
				}
			}
		})
	}
	if cfg.UDPTimeout > 0 {
		s.goTracked(func() { s.sweepUDPFlows(runCtx, cfg.UDPTimeout) })
	}
	if err := s.bringUpLink(runCtx, cfg, cancel); err != nil {
		return err
	}
	go func() {
		<-runCtx.Done()
		s.closeSession()
	}()
	s.serve(runCtx)
	return nil
}
