// package transport defines transport abstractions and registry
package transport

import (
	"context"
	"errors"
	"fmt"
	"net/netip"
	"sync"
	"time"

	"github.com/crossloom/crossloom/transport/rtc/internal/auth"
	"github.com/crossloom/crossloom/transport/rtc/internal/engine"
	enginebuiltin "github.com/crossloom/crossloom/transport/rtc/internal/engine/builtin"
	"github.com/crossloom/crossloom/transport/rtc/internal/protect"
)

var ErrTransportNotFound = errors.New("transport not found")

var ErrOptionsTypeMismatch = errors.New("transport options type mismatch")

var ErrPeerIdentityUnsupported = errors.New("peer identity unsupported")

var ErrInvalidPeerID = errors.New("invalid peer id")

type Features struct {
	MaxPayloadSize int
	// reports whether the transport carries unordered, lossy datagrams next to
	// the byte stream
	Datagram bool
	// asks the layer that seals frames into messages to leave at least this
	// long between two small messages and to carry the frames written in
	// between together in the next one
	WriteInterval time.Duration
}

var ErrDatagramUnsupported = errors.New("transport does not support datagrams")

// implemented by transports that can send unordered, lossy datagrams
// independently of the reliable byte stream
type DatagramTransport interface {
	Transport
	SendDatagram(data []byte) error
	DatagramCanSend() bool
}

// implemented by datagram transports that can address individual remote
// endpoints
type PeerDatagramTransport interface {
	DatagramTransport
	SendDatagramTo(peerID string, data []byte) error
}

// defines a byte transport independent of the underlying provider
type Transport interface {
	Connect(ctx context.Context) error
	Send(data []byte) error
	Close() error
	SetReconnectCallback(cb func())
	SetShouldReconnect(fn func() bool)
	SetEndedCallback(cb func(string))
	WatchConnection(ctx context.Context)
	CanSend() bool
	Features() Features
	// asks the underlying provider (engine) to tear down and re-establish the
	// SFU connection
	Reconnect(reason string)
}

// implemented by transports that can route control-plane traffic independently
// of the bulk data plane
type ControlPlane interface {
	// sends a raw encrypted frame on the control-plane channel
	ControlSend(data []byte) error
	// registers the callback invoked for every frame received on the
	// control-plane channel
	SetControlOnData(cb func([]byte))
	// reports whether the control-plane is ready to send
	ControlCanSend() bool
}

// implemented by transports whose provider can identify and address individual
// remote endpoints
type PeerTransport interface {
	Transport
	SendTo(peerID string, data []byte) error
	SupportsPeerRouting() bool
}

// implemented by transports that support per-peer isolated control planes
type PeerControlPlane interface {
	// sends a control frame to a specific peer
	ControlSendTo(peerID string, data []byte) error
	// registers the callback invoked when a control frame arrives for any peer
	SetControlOnPeerData(cb func(peerID string, data []byte))
	// reports whether the control plane for a specific peer is ready to send
	ControlPeerCanSend(peerID string) bool
}

// implemented by transports whose provider can signal when a remote peer has
// appeared
type PeerReadyTransport interface {
	WaitForPeer(ctx context.Context) error
}

// implemented by transports that can say whether any remote participant has
// sent a well-formed frame yet, authenticated or not
type PeerObserver interface {
	PeerSeen() bool
}

// implemented by transports that authenticate a routing peer through the
// encrypted handshake before accepting its data-plane frames
type PeerIdentity interface {
	LocalPeerID() string
	ConfirmPeer(peerID string) error
}

// implemented by transports whose peer-restart heuristics want corroborating
// evidence from a session-specific liveness signal before acting on
// provider-level noise (e.g. unrelated room participants)
type LinkHealthObserver interface {
	NotifyLinkHealth(unhealthy bool)
}

// implemented by transports whose carrier session can find its link lost on its
// own while every state it reads still says up
type LinkLossReporter interface {
	SetLinkLostHandler(cb func(reason string)) bool
}

// implemented by transports (and engines) that latch onto a single remote peer
// and can be told to forget it
type PeerResetter interface {
	ResetPeer()
}

type Options interface {
	TransportOptions()
}

func OptionsAs[T Options](cfg Config, name string) (T, error) {
	var zero T

	if cfg.Options == nil {
		return zero, nil
	}

	opts, ok := cfg.Options.(T)
	if !ok {
		return zero, fmt.Errorf("%w: %s: got %T", ErrOptionsTypeMismatch, name, cfg.Options)
	}

	return opts, nil
}

// bounds the frame rate every video transport derives its writer tick from.
// time.Second/FPS truncates to zero above one billion
const MaxFPS = 240

// clamps fps into (0, MaxFPS], substituting def when it is unset
func NormalizeFPS(fps, def int) int {
	if fps <= 0 {
		return def
	}
	if fps > MaxFPS {
		return MaxFPS
	}
	return fps
}

type TrafficConfig struct {
	MaxPayloadSize int
	MinDelay       time.Duration
	MaxDelay       time.Duration
}

// holds common transport configuration applicable to every transport
type Config struct {
	// the auth-provider name; engine/URL/token are resolved through it
	Provider string
	RoomURL  string
	// URL, Token are forwarded to provider.Config for the "none" auth provider
	// (direct engine access without a service-specific auth flow)
	Engine string
	URL    string
	Token  string
	// an optional pre-issued account token forwarded to the auth provider (e.g.
	// a WB Stream account token)
	ProviderToken string
	HostPair      auth.HostPair
	GuestFile     string
	ChannelID     string
	DeviceID      string
	Name          string
	OnData        func([]byte)
	OnPeerData    func(peerID string, data []byte)
	// and OnPeerDatagram receive the lossy datagram lane; a transport without
	// one never calls them
	OnDatagram     func([]byte)
	OnPeerDatagram func(peerID string, data []byte)
	DNSServer      string
	Resolver       protect.Lookup
	DTLSProfile    engine.DTLSProfile
	// ice.local_ip, the address ICE gathers on: host candidates and the
	// bases of the UDP reflexive and relay ones
	ICELocalIP netip.Addr
	// ice.ports, the range ICE takes the local ports of its host and
	// server reflexive candidates from
	ICEUDPPorts engine.PortRange

	// makes single-peer engines ignore broadcast frames from unrelated clients
	// until a peer sends a frame addressed to this session's local epoch
	RequireTargetedPeer bool

	// tells the engine it serves many peers
	ServerSide bool

	// the ICE mode this side asks for where the room link carries no hint
	// (roomhint)
	DefaultICE string

	// carries transport-specific tuning
	Options Options

	// controls payload-size and pacing shaping applied around the underlying
	// transport's Send
	Traffic TrafficConfig
}

// projects the provider-facing part of the transport config onto the engine
// builder config
func (c Config) EngineConfig() enginebuiltin.Config {
	return enginebuiltin.Config{
		RoomURL:             c.RoomURL,
		Name:                c.Name,
		OnData:              c.OnData,
		OnPeerData:          c.OnPeerData,
		OnDatagram:          c.OnDatagram,
		OnPeerDatagram:      c.OnPeerDatagram,
		DNSServer:           c.DNSServer,
		Resolver:            c.Resolver,
		DTLSProfile:         c.DTLSProfile,
		ICELocalIP:          c.ICELocalIP,
		ICEUDPPorts:         c.ICEUDPPorts,
		RequireTargetedPeer: c.RequireTargetedPeer,
		ServerSide:          c.ServerSide,
		Engine:              c.Engine,
		URL:                 c.URL,
		Token:               c.Token,
		ProviderToken:       c.ProviderToken,
		HostPair:            c.HostPair,
		GuestFile:           c.GuestFile,
		DefaultICE:          c.DefaultICE,
	}
}

// resolves the configured provider and opens an engine session
func (c Config) OpenEngine(ctx context.Context) (engine.Session, error) {
	sess, err := enginebuiltin.Open(ctx, c.Provider, c.EngineConfig())
	if err != nil {
		return nil, fmt.Errorf("open engine session: %w", err)
	}

	return sess, nil
}

type Factory func(ctx context.Context, cfg Config) (Transport, error)

var (
	registryMu sync.RWMutex
	registry   = make(map[string]Factory)
)

func Register(name string, factory Factory) {
	registryMu.Lock()
	defer registryMu.Unlock()

	registry[name] = factory
}

func New(ctx context.Context, name string, cfg Config) (Transport, error) {
	registryMu.RLock()
	factory, ok := registry[name]
	registryMu.RUnlock()

	if !ok {
		return nil, fmt.Errorf("%w: %q", ErrTransportNotFound, name)
	}

	return factory(ctx, cfg)
}
