// package engine defines the wire-level transport engine that connects to a
// remote SFU. An engine is independent of how the room credentials were
// obtained
package engine

import (
	"context"
	"errors"
	"net/netip"
	"sync"
	"time"

	"github.com/pion/webrtc/v4"

	"github.com/crossloom/crossloom/transport/rtc/internal/protect"
)

var (
	ErrEngineNotFound = errors.New("engine not found")
	ErrInvalidPeerID  = errors.New("invalid peer id")
)

// produced by an auth provider - duplicated here to avoid an import cycle
// between engine and auth
type Credentials struct {
	URL   string
	Token string
	Extra map[string]string
}

type Config struct {
	URL        string
	Token      string
	Name       string
	Extra      map[string]string
	OnData     func([]byte)
	OnPeerData func(peerID string, data []byte)
	// receives unordered, lossy datagram payloads
	OnDatagram     func([]byte)
	OnPeerDatagram func(peerID string, data []byte)
	DNSServer      string
	Resolver       protect.Lookup
	// selects a fixed ClientHello profile for this session; empty keeps the
	// stock Pion handshake
	DTLSProfile DTLSProfile
	// when valid, is ice.local_ip, the address ICE gathers on
	ICELocalIP netip.Addr
	// when set, is ice.ports, the range ICE takes the local ports of
	// its host and server reflexive candidates from
	ICEUDPPorts PortRange
	// asks engines that multiplex room-wide messages to ignore single-peer
	// broadcast frames until the remote has addressed this session's local
	// epoch
	RequireTargetedPeer bool
	// true when the transport above serves many peers (the server end); false
	// for the client end
	ServerSide bool
	Refresh    func(ctx context.Context) (Credentials, error)
}

type Session interface {
	Connect(ctx context.Context) error
	Send(data []byte) error
	Close() error
	SetReconnectCallback(cb func())
	SetShouldReconnect(fn func() bool)
	SetEndedCallback(cb func(string))
	WatchConnection(ctx context.Context)
	CanSend() bool
	// reports whether the subscriber PC is connected
	SubscriberCanSend() bool
	GetBufferedAmount() uint64
	// asks the engine to tear down and re-establish the underlying SFU
	// connection
	Reconnect(reason string)
}

// implemented by engines that can address byte payloads to a specific remote
// endpoint and report the sender endpoint on receive
type PeerSession interface {
	SendTo(peerID string, data []byte) error
}

// implemented by engines that can send unordered, lossy datagrams independently
// of the reliable byte stream
type DatagramSession interface {
	SendDatagram(data []byte) error
	DatagramCanSend() bool
}

// implemented by engines that can address lossy datagrams to a specific remote
// endpoint
type PeerDatagramSession interface {
	SendDatagramTo(peerID string, data []byte) error
}

// implemented by engines that can signal when a remote peer has appeared in the
// shared room
type PeerReadySession interface {
	WaitForPeer(ctx context.Context) error
}

// implemented by engines that expose and confirm routing identities carried
// inside the encrypted tunnel handshake
type PeerIdentity interface {
	LocalPeerID() string
	ConfirmPeer(peerID string) error
}

// implemented by engines that retain a remote peer binding
type PeerResetter interface {
	ResetPeer()
}

// implemented by engines that keep send state per remote peer under the
// server's peer sessions
type PeerRetirer interface {
	RetirePeer(peerID string)
}

// implemented by engines whose service polices how fast one participant may
// publish
type PublishRateLimited interface {
	// the ceiling in bytes a second, or 0 for none
	PublishRateLimit() int
}

// implemented by engines whose relay holds the video it forwards for a while
type VideoHolder interface {
	// the most it adds to a round trip
	VideoHold() time.Duration
}

// implemented by engines whose service forwards video in one codec and not the
// VP8 a video transport would publish on its own
type VideoCodecSelector interface {
	// the MIME type a published track has to carry, e.g. webrtc.MimeTypeVP9
	VideoCodec() string
}

// implemented by engines whose relay asks a publisher for a keyframe (RTCP PLI
// or FIR) and forwards nothing of its track until one arrives
type KeyframeRequestSource interface {
	SetKeyframeRequestHandler(cb func())
}

// implemented by engines that can find their link lost while every state they
// read still says up
type LinkLossSource interface {
	SetLinkLostHandler(cb func(reason string))
}

// implemented by engines that can exchange video tracks
type VideoTrackCapable interface {
	AddVideoTrack(track webrtc.TrackLocal) error
	SetVideoTrackHandler(cb func(*webrtc.TrackRemote, *webrtc.RTPReceiver))
}

type Factory func(ctx context.Context, cfg Config) (Session, error)

var (
	registryMu sync.RWMutex
	registry   = make(map[string]Factory)
)

func Register(name string, factory Factory) {
	registryMu.Lock()
	defer registryMu.Unlock()

	registry[name] = factory
}

func New(ctx context.Context, name string, cfg Config) (Session, error) {
	registryMu.RLock()
	factory, ok := registry[name]
	registryMu.RUnlock()
	if !ok {
		return nil, ErrEngineNotFound
	}
	return factory(ctx, cfg)
}
