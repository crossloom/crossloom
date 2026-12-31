// package vp8channel disguises a KCP-based byte transport as a stream of valid
// VP8 keyframes so SFUs that validate bitstream conformance let the payload
// through
package vp8channel

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pion/webrtc/v4"

	"github.com/crossloom/crossloom/transport/rtc/internal/logger"
	"github.com/crossloom/crossloom/transport/rtc/internal/transport"
	"github.com/crossloom/crossloom/transport/rtc/internal/transport/common"
)

const (
	defaultMaxPayloadSize = 60 * 1024
	defaultConnectTimeout = 60 * time.Second
	// the read buffer each track reader holds. pion cannot hand over a packet
	// larger than its own receive MTU of 8192 bytes
	rtpBufSize = 8192
	// bounds KCP packets waiting for the paced writer
	outboundQueueSize = 1536
	// the queue for the control-plane KCP. Control messages are tiny (ping/pong
	// JSON frames)
	controlOutboundQueueSize = 2048 // sized for ~20s publisher reconnect window at 20ms tick
	// bounds the packets that only acknowledge the peer, which the data lane
	// writes ahead of the data, a batch a frame
	ackQueueSize         = 256
	inboundQueueSize     = 4096
	canSendHighWatermark = 90 // percent
	keepaliveIdlePeriod  = 100 * time.Millisecond
	// for so long after the last data a frame goes out every tick: telemost takes
	// 370 ms over a frame at 10 of them a second and 150 at 60
	keepaliveBusy = time.Second
	// how often a bare, fully decodable VP8 keyframe is injected even while
	// bulk data flows
	forceKeepalivePeriod = 2 * time.Second
	// the least time between two keyframes written because the relay asked
	keyframeRequestGap = 100 * time.Millisecond
	keyframeAskedGap   = 500 * time.Millisecond
	publishBurstBytes  = 2 * defaultMaxPayloadSize
	// how long the latched peer must be silent before a frame from a different
	// epoch is read as a server restart
	defaultPeerRestartGrace = 6 * time.Second
)

var (
	ErrTransportClosed = errors.New("vp8channel transport closed")
)

type videoSession = common.SubscriberVideoSession

type streamTransport struct {
	common.Lifecycle

	stream videoSession
	track  *webrtc.TrackLocalStaticSample
	// the codec the frames ride as; nil is the transport's own VP8 (carrier.go)
	carrier  *carrier
	dressBuf []byte
	// a relay's request for a keyframe, answered by the writer on its next tick
	// (requestKeyframe)
	keyframeWanted atomic.Bool
	// a keyframe is sent only when the relay asks. telemost goes silent for a
	// third of a second after each one
	keyframesAsked bool
	// what the relay adds to a round trip
	videoHold time.Duration
	// when the last frame with data went out
	lastData atomic.Int64
	// serializes all track.WriteSample calls. pion's WriteSample is not safe
	// for concurrent use
	writeMu sync.Mutex
	// when set, replaces the real track.WriteSample call
	sampleWriter   func([]byte) bool
	onData         func([]byte)
	onPeerData     func(peerID string, data []byte)
	onDatagram     func([]byte)
	onPeerDatagram func(peerID string, data []byte)
	// records which side of the link this is
	serverMode bool

	// carries bulk traffic, control carries handshake and liveness
	data    *kcpPlane
	control *kcpPlane
	// the lossy lane: whole frames the writer sends as they are, bypassing KCP,
	// after control and before bulk data
	datagram chan []byte

	// / onPeerControlData are swapped in by the upper layer at any time and
	// read on every received control frame
	onControlData     atomic.Pointer[func([]byte)]
	onPeerControlData atomic.Pointer[func(peerID string, data []byte)]

	closeCh    chan struct{}
	writerDone chan struct{}
	closed     atomic.Bool
	writerUp   atomic.Bool
	writerOnce sync.Once

	frameInterval time.Duration
	batchSize     int

	// localEpoch is stamped into every outgoing VP8 frame
	bindingToken uint32
	epochMu      sync.RWMutex
	localEpoch   uint32
	peerEpoch    atomic.Uint32

	// stamps the wall-clock time of the most recent frame from the latched peer
	// epoch, peerRestarting guards the provider rebuild from firing more than
	// once per restart
	lastPeerFrameNano atomic.Int64
	peerRestarting    atomic.Bool
	peerRestartGrace  time.Duration
	linkUnhealthy     atomic.Bool

	// probeEvery and growEvery tune when a data lane counts its direction as
	// dark, how often it probes it then
	blackoutAfter time.Duration
	probeEvery    time.Duration
	growEvery     time.Duration

	peerConfirmed atomic.Bool
	// records that any foreign epoch sent a well-formed frame with our binding
	// token since the last plane restart (transport.PeerObserver)
	peerSeen atomic.Bool

	// applies the optional traffic policy to the bulk data path only; the
	// control plane must stay unpaced
	shaper *transport.Shaper

	// holds the whole track under the rate the engine's service tolerates from
	// one publisher, and is nil when it polices none
	limiter *common.PublishLimiter
	// the KCP send window every plane of this transport runs with
	sendWindow int

	// holds one session per remote epoch in server mode
	peers peerTable
}

// creates a vp8channel transport backed by a provider engine
func New(ctx context.Context, cfg transport.Config) (transport.Transport, error) {
	opts, err := optionsFrom(cfg)
	if err != nil {
		return nil, err
	}

	// payloads ride the video track, so the engine stays in pure-video mode
	engineCfg := cfg
	engineCfg.ServerSide = cfg.OnPeerData != nil
	engineCfg.OnData = nil
	engineCfg.OnPeerData = nil

	session, err := engineCfg.OpenEngine(ctx)
	if err != nil {
		return nil, err
	}

	stream, err := common.NewEngineVideoSession(session)
	if err != nil {
		return nil, fmt.Errorf("open video session: %w", err)
	}

	// the relay behind the engine decides what the frames ride as: VP8 unless
	// the engine names another codec
	ride, err := carrierFor(stream.VideoCodec())
	if err != nil {
		_ = stream.Close()
		return nil, err
	}

	track, err := common.NewVideoTrack(ride.capability, "vp8channel", ride.trackOptions...)
	if err != nil {
		return nil, fmt.Errorf("build video track: %w", err)
	}

	tr := newStreamTransport(stream, track, cfg, opts)
	tr.carrier = ride
	if stream.SetKeyframeRequestHandler(tr.requestKeyframe) && !ride.keyframes {
		tr.keyframesAsked, ride.dress = true, vp8Dress
	}

	if err := stream.AddTrack(track); err != nil {
		return nil, fmt.Errorf("attach local video track: %w", err)
	}
	stream.SetTrackHandler(tr.handleRemoteTrack)

	return tr, nil
}

func newStreamTransport(
	stream videoSession,
	track *webrtc.TrackLocalStaticSample,
	cfg transport.Config,
	opts Options,
) *streamTransport {
	limiter := common.NewPublishLimiter(common.PublishRateLimit(stream), publishBurstBytes)
	window := kcpSndWnd
	if limiter != nil {
		window = kcpPacedSndWnd
	}
	tr := &streamTransport{
		Lifecycle:        common.NewLifecycle(stream),
		stream:           stream,
		track:            track,
		onData:           cfg.OnData,
		onPeerData:       cfg.OnPeerData,
		onDatagram:       cfg.OnDatagram,
		onPeerDatagram:   cfg.OnPeerDatagram,
		serverMode:       cfg.OnPeerData != nil,
		datagram:         make(chan []byte, datagramQueueSize),
		closeCh:          make(chan struct{}),
		writerDone:       make(chan struct{}),
		frameInterval:    time.Second / time.Duration(opts.FPS),
		batchSize:        opts.BatchSize,
		bindingToken:     channelBindingToken(cfg),
		limiter:          limiter,
		sendWindow:       window,
		videoHold:        common.VideoHold(stream),
		localEpoch:       randomEpoch(),
		peerRestartGrace: defaultPeerRestartGrace,
	}

	tr.data = newDataPlane(outboundQueueSize, func(data []byte) {
		if tr.onData != nil {
			tr.onData(data)
		}
	})
	tr.control = newKCPPlane(controlOutboundQueueSize, tr.deliverControlData)
	tr.data.sndWnd, tr.control.sndWnd = tr.sendWindow, tr.sendWindow

	tr.shaper = transport.NewShaper(cfg.Traffic, tr.Features())

	return tr
}

// brings up the provider, both KCP planes and the paced writer
func (p *streamTransport) Connect(ctx context.Context) error {
	connectCtx, cancel := context.WithTimeout(ctx, defaultConnectTimeout)
	defer cancel()

	if err := p.stream.Connect(connectCtx); err != nil {
		return fmt.Errorf("connect stream: %w", err)
	}

	// start both planes eagerly so Send/CanSend work immediately after Connect
	switch started, err := p.data.start(p.epochHeader()); {
	case err != nil:
		logger.Infof("vp8channel: startKCP failed: %v", err)
	case started:
		logger.Infof("vp8channel: KCP started localEpoch=0x%08x", p.localEpochValue())
	}

	switch started, err := p.control.start(p.controlEpochHeader()); {
	case err != nil:
		logger.Infof("vp8channel: startControlKCP failed: %v", err)
	case started:
		logger.Infof("vp8channel: control KCP started epoch=0x%08x", p.controlEpochValue())
	}

	p.writerOnce.Do(func() {
		p.writerUp.Store(true)
		go p.writerLoop()

		// only the multi-peer (server) side accumulates per-peer sessions, so
		// only that side needs the reaper
		if p.serverMode {
			go p.sweepPeers()
		}
	})

	return nil
}

func (p *streamTransport) Send(data []byte) error {
	return p.shaper.Send(p.send, data)
}

func (p *streamTransport) send(data []byte) error {
	return p.sendVia(p.data.get(), data)
}

// transmits data to a specific peer identified by its epoch hex string
func (p *streamTransport) SendTo(peerID string, data []byte) error {
	return p.shaper.Send(func(payload []byte) error {
		return p.sendToPeer(peerID, payload, p.peerDataFor)
	}, data)
}

func (p *streamTransport) sendVia(rt *kcpRuntime, data []byte) error {
	if p.closed.Load() || rt == nil {
		return ErrTransportClosed
	}

	return rt.send(data)
}

// resolves peerID and sends through the runtime pick returns
func (p *streamTransport) sendToPeer(peerID string, data []byte, pick func(uint32) *kcpRuntime) error {
	if p.closed.Load() {
		return ErrTransportClosed
	}

	epoch, err := parsePeerID(peerID)
	if err != nil {
		return fmt.Errorf("vp8channel: invalid peerID %q: %w", peerID, err)
	}

	return p.sendVia(pick(epoch), data)
}

// returns the bulk KCP of a known peer, without creating one
func (p *streamTransport) peerDataFor(epoch uint32) *kcpRuntime {
	sess := p.peers.lookup(epoch)
	if sess == nil {
		return nil
	}

	return sess.data
}

// reports whether this transport can address individual peers
func (p *streamTransport) SupportsPeerRouting() bool {
	return p.serverMode
}

// returns the local data epoch in the transport routing format
func (p *streamTransport) LocalPeerID() string {
	return formatPeerID(p.localEpochValue())
}

// binds the single-peer data plane to an authenticated remote epoch
func (p *streamTransport) ConfirmPeer(peerID string) error {
	epoch, err := parsePeerID(peerID)
	if err != nil {
		return fmt.Errorf("vp8channel: confirm peer: %w", err)
	}
	if epoch == 0 || epoch&controlEpochFlag != 0 {
		return fmt.Errorf("vp8channel: %w: data epoch 0x%08x", transport.ErrInvalidPeerID, epoch)
	}

	if rt := p.data.get(); rt != nil {
		rt.setHeader(buildEpochHeaderTo(p.bindingToken, p.localEpochValue(), epoch))
	}
	p.peerEpoch.Store(epoch)
	p.lastPeerFrameNano.Store(time.Now().UnixNano())
	p.peerRestarting.Store(false)
	p.peerConfirmed.Store(true)
	logger.Infof("vp8channel: authenticated peer epoch=0x%08x", epoch)
	return nil
}

// tears down both planes, every peer session and the provider
func (p *streamTransport) Close() error {
	if p.closed.CompareAndSwap(false, true) {
		close(p.closeCh)

		p.data.close()
		p.control.close()
		p.peers.closeAll()
		p.drainDatagramQueue()

		if p.writerUp.Load() {
			<-p.writerDone
		}
		if err := p.stream.Close(); err != nil {
			return fmt.Errorf("close stream: %w", err)
		}
	}
	return nil
}

// PeerResetter is satisfied so upper layers can restart the KCP state machine
var _ transport.PeerResetter = (*streamTransport)(nil)

// drops queued KCP traffic and starts a fresh KCP state machine while keeping
// the provider connection alive
func (p *streamTransport) ResetPeer() {
	p.restartPlanes()
}

// rotates the data epoch and restarts both KCP planes on it
func (p *streamTransport) restartPlanes() {
	p.peerConfirmed.Store(false)
	p.peerSeen.Store(false)
	p.peerEpoch.Store(0)
	p.data.restart(p.rotateEpochHeader())
	p.control.restart(p.controlEpochHeader())
	p.readdressPeers()
}

func (p *streamTransport) PeerSeen() bool { return p.peerSeen.Load() }

func (p *streamTransport) NotifyLinkHealth(unhealthy bool) {
	p.linkUnhealthy.Store(unhealthy)
}

func (p *streamTransport) SetLinkLostHandler(cb func(reason string)) bool {
	reporter, ok := p.stream.(transport.LinkLossReporter)
	return ok && reporter.SetLinkLostHandler(cb)
}

var _ transport.LinkLossReporter = (*streamTransport)(nil)

func (p *streamTransport) SetReconnectCallback(cb func()) {
	p.stream.SetReconnectCallback(func() {
		p.restartPlanes()
		if cb != nil {
			cb()
		}
	})
}

// blocks until the remote peer has been authenticated by the encrypted
// handshake, or ctx is cancelled
func (p *streamTransport) WaitForPeer(ctx context.Context) error {
	const pollInterval = 50 * time.Millisecond
	for {
		if p.peerConfirmed.Load() {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("wait for peer: %w", ctx.Err())
		case <-time.After(pollInterval):
		}
	}
}

// the shape every CanSend variant shares: the transport is open, the KCP
// session exists and the provider accepts writes
func (p *streamTransport) ready(rt *kcpRuntime, providerReady func() bool) bool {
	return !p.closed.Load() && rt != nil && providerReady()
}

// reports whether the bulk data plane is ready and its queue has room
func (p *streamTransport) CanSend() bool {
	return p.ready(p.data.get(), p.stream.CanSend) &&
		len(p.data.out) < cap(p.data.out)*canSendHighWatermark/100
}

func (p *streamTransport) Features() transport.Features {
	return p.shaper.Features(transport.Features{MaxPayloadSize: defaultMaxPayloadSize, Datagram: true})
}
