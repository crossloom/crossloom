// package videochannel provides a byte transport over a visual video stream
package videochannel

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pion/interceptor"
	"github.com/pion/rtp"
	"github.com/pion/webrtc/v4"
	"github.com/pion/webrtc/v4/pkg/media"
	"github.com/pion/webrtc/v4/pkg/media/samplebuilder"

	"github.com/crossloom/crossloom/transport/rtc/internal/logger"
	"github.com/crossloom/crossloom/transport/rtc/internal/transport"
	"github.com/crossloom/crossloom/transport/rtc/internal/transport/common"
)

const (
	defaultMaxPayloadSize = 16 * 1024
	defaultFragmentSize   = 256
	defaultAckTimeout     = 1 * time.Second
	defaultConnectTimeout = 30 * time.Second
	// bounds retransmission of the fragments still unacked after one ack budget
	maxSendAttempts      = 20
	sampleBuilderMaxLate = 128
	// caps how many remote tracks get a decoder
	maxRemoteDecoders = 8
	// bounds the encoded frames a track's reader hands its decoder, a second at
	// the default 30 fps
	sampleQueueDepth = 32
	// how many frames the writer emits per tick
	writerBatchSize = 1
)

var (
	ErrAckTimeout      = errors.New("videochannel ack timeout")
	ErrTransportClosed = errors.New("videochannel transport closed")
)

type streamTransport struct {
	common.Lifecycle

	stream      common.VideoSession
	track       *webrtc.TrackLocalStaticSample
	codec       codecSpec
	encoder     *goEncoder
	encoderMu   sync.Mutex
	decoderMu   sync.Mutex
	decoders    map[*goDecoder]struct{}
	onData      func([]byte)
	queue       *common.OutboundQueue
	sender      *common.Sender
	reassembler *common.Reassembler

	closeCh     chan struct{}
	writerDone  chan struct{}
	closed      atomic.Bool
	writerUp    atomic.Bool
	startWriter sync.Once

	videoW          int
	videoH          int
	videoFPS        int
	videoQRSize     int
	videoQRRecovery string
	videoCodec      string
	videoTileModule int
	videoTileRS     int
	visualOnce      sync.Once
	visual          *visualCodec
	visualErr       error
	remoteRole      byte
	bindingToken    uint32
	shaper          *transport.Shaper
}

// creates a visual videochannel transport backed by a provider engine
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

	// every provider negotiates VP8 outbound; inbound follows whatever the
	// remote announces
	codec := vp8CodecSpec()
	track, err := common.NewVideoTrack(codec.capability, "videochannel")
	if err != nil {
		return nil, fmt.Errorf("build video track: %w", err)
	}

	tr := newStreamTransport(stream, track, codec, cfg, opts)

	if err := stream.AddTrack(track); err != nil {
		return nil, fmt.Errorf("attach local video track: %w", err)
	}
	stream.SetTrackHandler(tr.handleRemoteTrack)

	return tr, nil
}

func newStreamTransport(
	stream common.VideoSession,
	track *webrtc.TrackLocalStaticSample,
	codec codecSpec,
	cfg transport.Config,
	opts Options,
) *streamTransport {
	closeCh := make(chan struct{})
	tr := &streamTransport{
		Lifecycle:       common.NewLifecycle(stream),
		stream:          stream,
		track:           track,
		codec:           codec,
		onData:          cfg.OnData,
		queue:           common.NewOutboundQueue(closeCh, ErrTransportClosed),
		reassembler:     common.NewReassembler(256),
		closeCh:         closeCh,
		writerDone:      make(chan struct{}),
		decoders:        make(map[*goDecoder]struct{}),
		videoW:          opts.Width,
		videoH:          opts.Height,
		videoFPS:        opts.FPS,
		videoQRSize:     opts.QRSize,
		videoQRRecovery: opts.QRRecovery,
		videoCodec:      opts.Codec,
		videoTileModule: opts.TileModule,
		videoTileRS:     opts.TileRS,
		remoteRole:      common.RemoteRole(cfg.DeviceID),
		bindingToken:    common.BindingToken(cfg.ChannelID, cfg.RoomURL),
	}

	tr.sender = common.NewSender(common.SenderConfig{
		Role:          common.LocalRole(cfg.DeviceID),
		Binding:       tr.bindingToken,
		FragmentSize:  opts.QRSize,
		MaxAttempts:   maxSendAttempts,
		FrameInterval: tr.frameInterval(),
		BatchSize:     writerBatchSize,
		AckFloor:      defaultAckTimeout,
	}, tr.queue)

	tr.shaper = transport.NewShaper(cfg.Traffic, tr.Features())

	return tr
}

func (p *streamTransport) Connect(ctx context.Context) error {
	connectCtx, cancel := context.WithTimeout(ctx, defaultConnectTimeout)
	defer cancel()

	encoder := newGoEncoder(p.videoW, p.videoH, p.videoFPS)

	if err := p.stream.Connect(connectCtx); err != nil {
		encoder.Close()
		return fmt.Errorf("connect stream: %w", err)
	}

	p.encoderMu.Lock()
	if p.closed.Load() {
		p.encoderMu.Unlock()
		encoder.Close()
		return ErrTransportClosed
	}
	if p.encoder != nil {
		p.encoder.Close()
	}
	p.encoder = encoder
	p.encoderMu.Unlock()

	p.startWriter.Do(func() {
		p.writerUp.Store(true)
		go p.writerLoop()
	})

	return nil
}

// transmits data through the transport with per-fragment retransmits
func (p *streamTransport) Send(data []byte) error {
	return p.shaper.Send(p.send, data)
}

func (p *streamTransport) send(data []byte) error {
	if p.closed.Load() {
		return ErrTransportClosed
	}

	err := p.sender.Send(data)
	switch {
	case err == nil:
		return nil
	case errors.Is(err, common.ErrAckTimeout):
		return ErrAckTimeout
	default:
		return fmt.Errorf("send fragments: %w", err)
	}
}

func (p *streamTransport) frameInterval() time.Duration {
	fps := p.videoFPS
	if fps <= 0 {
		fps = defaultFPS
	}
	return time.Second / time.Duration(fps)
}

func (p *streamTransport) Close() error {
	if p.closed.CompareAndSwap(false, true) {
		close(p.closeCh)

		p.encoderMu.Lock()
		if p.encoder != nil {
			p.encoder.Close()
		}
		p.encoderMu.Unlock()

		p.decoderMu.Lock()
		for decoder := range p.decoders {
			decoder.Close()
		}
		p.decoders = nil
		p.decoderMu.Unlock()

		if p.writerUp.Load() {
			<-p.writerDone
		}
		if err := p.stream.Close(); err != nil {
			return fmt.Errorf("close stream: %w", err)
		}
	}
	return nil
}

func (p *streamTransport) SetLinkLostHandler(cb func(reason string)) bool {
	reporter, ok := p.stream.(transport.LinkLossReporter)
	return ok && reporter.SetLinkLostHandler(cb)
}

var _ transport.LinkLossReporter = (*streamTransport)(nil)

func (p *streamTransport) SetReconnectCallback(cb func()) {
	p.stream.SetReconnectCallback(cb)
}

func (p *streamTransport) CanSend() bool {
	return !p.closed.Load() && p.stream.CanSend()
}

func (p *streamTransport) Features() transport.Features {
	maxPayload := defaultMaxPayloadSize
	if p.videoQRSize*64 > maxPayload {
		maxPayload = p.videoQRSize * 64
	}
	return p.shaper.Features(transport.Features{MaxPayloadSize: maxPayload})
}

func (p *streamTransport) writeIdleFrame(enc *goEncoder, frameDuration time.Duration) {
	rawFrame, err := p.renderFrame(nil)
	if err != nil {
		logger.Debugf("videochannel render idle error: %v", err)
		return
	}
	// the Go encoder copies grayscale input into its own pad buffer before
	// returning
	sample, err := enc.EncodeFrame(rawFrame)
	if err != nil {
		logger.Warnf("videochannel encoder idle error: %v", err)
		return
	}

	_ = p.track.WriteSample(media.Sample{Data: sample, Duration: frameDuration})
}

func (p *streamTransport) writePayloadFrame(enc *goEncoder, payload []byte, frameDuration time.Duration) {
	rawFrame, err := p.renderFrame(payload)
	if err != nil {
		logger.Debugf("videochannel render error: %v", err)
		return
	}

	sample, err := enc.EncodeFrame(rawFrame)
	if err != nil {
		logger.Warnf("videochannel encoder error: %v", err)
		return
	}

	_ = p.track.WriteSample(media.Sample{Data: sample, Duration: frameDuration})
}

func (p *streamTransport) writerLoop() {
	defer close(p.writerDone)
	defer func() {
		p.encoderMu.Lock()
		defer p.encoderMu.Unlock()
		if p.encoder != nil {
			p.encoder.Close()
		}
	}()

	frameDuration := p.frameInterval()
	ticker := time.NewTicker(frameDuration)
	defer ticker.Stop()

	for {
		select {
		case <-p.closeCh:
			return
		case <-ticker.C:
			payload, ok := p.queue.Next()
			if !ok {
				return
			}

			p.encoderMu.Lock()
			enc := p.encoder
			p.encoderMu.Unlock()

			if enc == nil {
				continue
			}

			if payload == nil {
				p.writeIdleFrame(enc, frameDuration)
			} else {
				p.writePayloadFrame(enc, payload, frameDuration)
			}
		}
	}
}

func (p *streamTransport) renderFrame(payload []byte) ([]byte, error) {
	visual, err := p.getVisualCodec()
	if err != nil {
		return nil, err
	}
	return visual.render(payload)
}

func (p *streamTransport) getVisualCodec() (*visualCodec, error) {
	p.visualOnce.Do(func() {
		p.visual, p.visualErr = newVisualCodec(
			p.videoW, p.videoH,
			p.videoCodec, p.videoQRRecovery,
			p.videoTileModule, p.videoTileRS,
		)
	})
	return p.visual, p.visualErr
}

func (p *streamTransport) extractFrame(frame []byte) ([]byte, error) {
	visual, err := p.getVisualCodec()
	if err != nil {
		return nil, err
	}
	return visual.extract(frame)
}

func (p *streamTransport) popDecoderFrames(decoder *goDecoder) {
	defer func() {
		p.decoderMu.Lock()
		if p.decoders != nil {
			delete(p.decoders, decoder)
		}
		p.decoderMu.Unlock()
		decoder.Close()
	}()

	for {
		select {
		case <-p.closeCh:
			return
		default:
		}

		frame, err := decoder.PopFrame()
		if err != nil {
			if !errors.Is(err, ErrTransportClosed) && !p.closed.Load() {
				logger.Warnf("videochannel decoder pop error: %v", err)
			}
			return
		}
		p.handleFrame(frame)
	}
}

type rtpSource interface {
	ReadRTP() (*rtp.Packet, interceptor.Attributes, error)
}

// reads a remote track, builds its frames and queues them for decodeSamples
// without ever waiting on the decoder. pion stamps a packet's transport-cc
// arrival time when the packet is read
func (p *streamTransport) readDecoderInput(
	track rtpSource, clockRate uint32, decoder *goDecoder, samples chan<- []byte, codec codecSpec,
) {
	defer close(samples)
	sb := samplebuilder.New(sampleBuilderMaxLate, codec.depacketizer(), clockRate)
	for {
		select {
		case <-p.closeCh:
			return
		case <-decoder.closeCh:
			return
		default:
		}

		packet, _, err := track.ReadRTP()
		if err != nil {
			return
		}

		sb.Push(packet)
		for sample := sb.Pop(); sample != nil; sample = sb.Pop() {
			select {
			case samples <- sample.Data:
			default:
				logger.Debugf("videochannel: %d frames wait for the decoder, dropping one", len(samples))
			}
		}
	}
}

// decodes the frames readDecoderInput queues, in order, until the reader stops
// or the decoder closes
func (p *streamTransport) decodeSamples(decoder *goDecoder, samples <-chan []byte) {
	for sample := range samples {
		if err := decoder.PushSample(sample); err != nil {
			if !p.closed.Load() {
				logger.Warnf("videochannel decoder push error: %v", err)
			}
			return
		}
	}
}

func (p *streamTransport) handleRemoteTrack(track *webrtc.TrackRemote, receiver *webrtc.RTPReceiver) {
	var codecs []webrtc.RTPCodecParameters
	if receiver != nil {
		codecs = receiver.GetParameters().Codecs
	}
	source, codec, ok := remoteSource(track, codecs)
	if !ok {
		logger.Warnf("videochannel unsupported remote codec: %s", track.Codec().MimeType)
		return
	}

	decoder := newGoDecoder()

	p.decoderMu.Lock()
	if p.closed.Load() || p.decoders == nil || len(p.decoders) >= maxRemoteDecoders {
		full := len(p.decoders) >= maxRemoteDecoders
		p.decoderMu.Unlock()
		decoder.Close()
		if full {
			logger.Warnf("videochannel: %d decoders already running, ignoring remote track", maxRemoteDecoders)
		}
		return
	}
	p.decoders[decoder] = struct{}{}
	p.decoderMu.Unlock()

	samples := make(chan []byte, sampleQueueDepth)
	go p.popDecoderFrames(decoder)
	go p.decodeSamples(decoder, samples)
	go p.readDecoderInput(source, track.Codec().ClockRate, decoder, samples, codec)
}

func (p *streamTransport) handleFrame(frame []byte) {
	payload, err := p.extractFrame(frame)
	if err != nil || len(payload) == 0 {
		if err != nil {
			logger.Debugf("videochannel extract visual payload error: %v", err)
		}
		return
	}

	decoded, err := common.DecodeFrame(payload)
	if err != nil {
		logger.Debugf("videochannel decode transport frame error: %v", err)
		return
	}
	if !p.acceptFrame(decoded) {
		return
	}

	switch decoded.Type {
	case common.FrameTypeAck:
		p.resolveAck(decoded.Seq, decoded.CRC, decoded.FragIdx)
	case common.FrameTypeData:
		p.handleInboundFrame(decoded)
	case common.FrameTypeHello:
		// videochannel has no idle beacon; nothing to do
	}
}

func (p *streamTransport) handleInboundFrame(frame common.Frame) {
	common.DeliverFragment(p.reassembler, frame, p.onData, p.sendAck)
}

func (p *streamTransport) sendAck(seq, crc uint32, fragIdx uint16) {
	p.sender.Ack(seq, crc, fragIdx)
}

func (p *streamTransport) resolveAck(seq, crc uint32, fragIdx uint16) {
	p.sender.Resolve(seq, crc, fragIdx)
}

// reports whether an inbound frame is addressed to this side
func (p *streamTransport) acceptFrame(frame common.Frame) bool {
	return frame.AcceptedBy(p.remoteRole, p.bindingToken)
}
