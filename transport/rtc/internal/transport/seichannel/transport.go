// package seichannel provides a byte transport over H264 SEI messages
package seichannel

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pion/webrtc/v4"
	"github.com/pion/webrtc/v4/pkg/media"

	"github.com/crossloom/crossloom/transport/rtc/internal/transport"
	"github.com/crossloom/crossloom/transport/rtc/internal/transport/common"
)

const (
	defaultFragmentSize   = 900
	defaultAckTimeout     = 3 * time.Second
	defaultFPS            = 30
	defaultBatchSize      = 64
	defaultConnectTimeout = 30 * time.Second
	// bounds retransmission of the fragments still unacked after one ack budget
	maxSendAttempts = 4
	// how many fragments the payload cap allows one message, and so one smux
	// frame, to need
	fragmentsPerMessage = 8
	// the H264 profile both the local track and its binding announce:
	// constrained baseline, non-interleaved
	h264FmtpLine = "level-asymmetry-allowed=1;packetization-mode=1;profile-level-id=42e01f"
	// how often the writer beacons while it has other things to write
	helloEvery = time.Second
)

var (
	ErrAckTimeout      = errors.New("seichannel ack timeout")
	ErrTransportClosed = errors.New("seichannel transport closed")
)

type streamTransport struct {
	common.Lifecycle

	stream      common.VideoSession
	track       *webrtc.TrackLocalStaticSample
	onData      func([]byte)
	queue       *common.OutboundQueue
	sender      *common.Sender
	reassembler *common.Reassembler
	// and ordered are the two halves of the ordered path: several messages in
	// flight out, delivery in the sender's order in
	window    *common.Window
	ordered   *common.Ordered
	hello     []byte
	deliverMu sync.Mutex

	closeCh     chan struct{}
	writerDone  chan struct{}
	closed      atomic.Bool
	writerUp    atomic.Bool
	peerReady   atomic.Bool
	peerOrdered atomic.Bool
	startWriter sync.Once

	fragmentSize  int
	frameInterval time.Duration
	batchSize     int
	remoteRole    byte
	bindingToken  uint32
	shaper        *transport.Shaper
}

// creates a seichannel transport backed by a provider
func New(ctx context.Context, cfg transport.Config) (transport.Transport, error) {
	opts, err := optionsFrom(cfg)
	if err != nil {
		return nil, err
	}

	// payloads ride the video track, so the engine stays in pure-video mode
	engineCfg := cfg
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

	track, err := common.NewVideoTrack(webrtc.RTPCodecCapability{
		MimeType:    webrtc.MimeTypeH264,
		ClockRate:   90000,
		Channels:    0,
		SDPFmtpLine: h264FmtpLine,
	}, "seichannel")
	if err != nil {
		return nil, fmt.Errorf("build video track: %w", err)
	}

	tr := newStreamTransport(stream, track, cfg, opts)

	if err := stream.AddTrack(track); err != nil {
		return nil, fmt.Errorf("attach local video track: %w", err)
	}
	stream.SetTrackHandler(tr.handleRemoteTrack)

	return tr, nil
}

func newStreamTransport(
	stream common.VideoSession,
	track *webrtc.TrackLocalStaticSample,
	cfg transport.Config,
	opts Options,
) *streamTransport {
	closeCh := make(chan struct{})
	tr := &streamTransport{
		Lifecycle:     common.NewLifecycle(stream),
		stream:        stream,
		track:         track,
		onData:        cfg.OnData,
		queue:         common.NewOutboundQueue(closeCh, ErrTransportClosed),
		reassembler:   common.NewReassembler(256),
		closeCh:       closeCh,
		writerDone:    make(chan struct{}),
		fragmentSize:  opts.FragmentSize,
		frameInterval: time.Second / time.Duration(opts.FPS),
		batchSize:     opts.BatchSize,
		remoteRole:    common.RemoteRole(cfg.DeviceID),
		bindingToken:  common.BindingToken(cfg.ChannelID, cfg.RoomURL),
	}

	role := common.LocalRole(cfg.DeviceID)
	tr.sender = common.NewSender(common.SenderConfig{
		Role:          role,
		Binding:       tr.bindingToken,
		FragmentSize:  opts.FragmentSize,
		MaxAttempts:   maxSendAttempts,
		FrameInterval: tr.frameInterval,
		BatchSize:     opts.BatchSize,
		AckFloor:      time.Duration(opts.AckTimeoutMS) * time.Millisecond,
	}, tr.queue)
	size := orderedBounds()
	tr.window = common.NewWindow(common.WindowConfig{
		Role:         role,
		Binding:      tr.bindingToken,
		FragmentSize: opts.FragmentSize,
		Messages:     size.messages,
		Bytes:        size.inFlight,
	}, tr.sender.Seq())
	tr.ordered = common.NewOrdered(size.ahead, size.held)
	tr.hello = common.EncodeHelloFeatures(role, tr.bindingToken, common.FeatureOrdered)

	tr.shaper = transport.NewShaper(cfg.Traffic, tr.Features())

	return tr
}

// bounds the ordered path: how many messages and bytes stay in flight
type orderedSize struct{ messages, inFlight, ahead, held int }

func orderedBounds() orderedSize {
	return orderedSize{}
}

func (p *streamTransport) Connect(ctx context.Context) error {
	connectCtx, cancel := context.WithTimeout(ctx, defaultConnectTimeout)
	defer cancel()

	if err := p.stream.Connect(connectCtx); err != nil {
		return fmt.Errorf("connect stream: %w", err)
	}

	p.startWriter.Do(func() {
		p.writerUp.Store(true)
		go p.writerLoop()
	})

	return nil
}

func (p *streamTransport) Send(data []byte) error {
	return p.shaper.Send(p.send, data)
}

func (p *streamTransport) send(data []byte) error {
	if p.closed.Load() {
		return ErrTransportClosed
	}

	send := p.sender.Send
	if p.peerOrdered.Load() && p.window != nil {
		send = p.window.Send
	}
	err := send(data)
	switch {
	case err == nil:
		return nil
	case errors.Is(err, common.ErrAckTimeout):
		return ErrAckTimeout
	case errors.Is(err, common.ErrWindowClosed):
		return ErrTransportClosed
	default:
		return fmt.Errorf("send fragments: %w", err)
	}
}

func (p *streamTransport) Close() error {
	if p.closed.CompareAndSwap(false, true) {
		close(p.closeCh)
		if p.window != nil {
			p.window.Close()
		}
		if p.writerUp.Load() {
			<-p.writerDone
		}
		if err := p.stream.Close(); err != nil {
			return fmt.Errorf("close stream: %w", err)
		}
	}
	return nil
}

func (p *streamTransport) SetReconnectCallback(cb func()) {
	p.stream.SetReconnectCallback(func() {
		p.resetPeerState()
		if cb != nil {
			cb()
		}
	})
}

// PeerResetter is satisfied so the liveness layer can drop peer state without
// rebuilding the provider connection
var _ transport.PeerResetter = (*streamTransport)(nil)

func (p *streamTransport) ResetPeer() {
	p.resetPeerState()
}

func (p *streamTransport) resetPeerState() {
	p.peerReady.Store(false)
	p.peerOrdered.Store(false)
	p.reassembler.Reset()
	if p.ordered != nil {
		p.ordered.Reset()
	}
	if p.window != nil {
		p.window.Reset()
	}
}

func (p *streamTransport) CanSend() bool {
	return !p.closed.Load() && p.peerReady.Load() && p.stream.CanSend()
}

func (p *streamTransport) Features() transport.Features {
	return p.shaper.Features(transport.Features{
		MaxPayloadSize: p.fragmentSize * fragmentsPerMessage,
	})
}

func (p *streamTransport) writerLoop() {
	defer close(p.writerDone)

	ticker := time.NewTicker(p.frameInterval)
	defer ticker.Stop()

	var (
		au        []byte
		payloads  [][]byte
		lastHello time.Time
	)

	for {
		select {
		case <-p.closeCh:
			return
		case now := <-ticker.C:
			var ok bool
			payloads, ok = p.collect(payloads[:0])
			if !ok {
				return
			}
			if len(payloads) == 0 || now.Sub(lastHello) >= helloEvery {
				payloads, lastHello = append(payloads, p.helloFrame()), now
			}
			au = buildVideoAccessUnitInto(au[:0], payloads)
			_ = p.track.WriteSample(media.Sample{Data: au, Duration: p.frameInterval})
		}
	}
}

// takes this tick's frames: the queue's acknowledgements and one-at-a-time
// fragments first, then the window's
func (p *streamTransport) collect(payloads [][]byte) ([][]byte, bool) {
	for len(payloads) < p.batchSize {
		frame, open := p.queue.Next()
		if !open {
			return payloads, false
		}
		if frame == nil {
			break
		}
		payloads = append(payloads, frame)
	}
	if p.window == nil || len(payloads) >= p.batchSize {
		return payloads, true
	}
	if !p.peerOrdered.Load() && p.window.InFlight() == 0 {
		return payloads, true
	}
	p.window.Drain(p.batchSize-len(payloads), func(frame []byte) bool {
		payloads = append(payloads, frame)
		return true
	})
	return payloads, true
}

// this side's beacon, which announces what it can do
func (p *streamTransport) helloFrame() []byte {
	if p.hello != nil {
		return p.hello
	}
	return p.sender.Hello()
}

// reads the peer's track and hands every SEI payload to the frame path as its
// packet arrives
func (p *streamTransport) handleRemoteTrack(track *webrtc.TrackRemote, _ *webrtc.RTPReceiver) {
	go func() {
		var (
			reader   packetReader
			payloads [][]byte
		)
		for {
			packet, _, err := track.ReadRTP()
			if err != nil {
				return
			}
			payloads = reader.payloads(packet, payloads[:0])
			for _, payload := range payloads {
				p.handlePayload(payload)
			}
		}
	}()
}

// decodes one SEI payload and routes the frame it carries
func (p *streamTransport) handlePayload(payload []byte) {
	// the track reader outlives Close by as long as it takes the peer's track
	// to end, which is exactly what Close causes
	if p.closed.Load() {
		return
	}
	frame, err := common.DecodeFrame(payload)
	if err != nil || !p.acceptFrame(frame) {
		return
	}

	p.peerReady.Store(true)

	switch frame.Type {
	case common.FrameTypeHello:
		p.peerOrdered.Store(frame.Features&common.FeatureOrdered != 0)
	case common.FrameTypeAck:
		p.resolveAck(frame.Seq, frame.CRC, frame.FragIdx)
	case common.FrameTypeData:
		p.handleInboundFrame(frame)
	case common.FrameTypeStream:
		p.handleStreamFrame(frame)
	}
}

func (p *streamTransport) handleStreamFrame(frame common.Frame) {
	if p.ordered == nil {
		return
	}
	p.deliverMu.Lock()
	defer p.deliverMu.Unlock()
	ack, ready := p.ordered.Push(frame)
	if ack {
		p.sendAck(frame.Seq, frame.CRC, frame.FragIdx)
	}
	for _, message := range ready {
		if p.onData != nil {
			p.onData(message)
		}
	}
}

func (p *streamTransport) handleInboundFrame(frame common.Frame) {
	common.DeliverFragment(p.reassembler, frame, p.onData, p.sendAck)
}

func (p *streamTransport) sendAck(seq, crc uint32, fragIdx uint16) {
	p.sender.Ack(seq, crc, fragIdx)
}

func (p *streamTransport) resolveAck(seq, crc uint32, fragIdx uint16) {
	if p.window != nil && p.window.Ack(seq, crc, fragIdx) {
		return
	}
	p.sender.Resolve(seq, crc, fragIdx)
}

// reports whether an inbound frame is addressed to this side
func (p *streamTransport) acceptFrame(frame common.Frame) bool {
	return frame.AcceptedBy(p.remoteRole, p.bindingToken)
}
