package jitsi

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/crossloom/crossloom/transport/rtc/internal/j"
	pioninterceptor "github.com/pion/interceptor"
	"github.com/pion/interceptor/pkg/nack"
	"github.com/pion/interceptor/pkg/twcc"
	"github.com/pion/webrtc/v4"

	"github.com/crossloom/crossloom/transport/rtc/internal/engine"
	"github.com/crossloom/crossloom/transport/rtc/internal/logger"
	"github.com/crossloom/crossloom/transport/rtc/internal/protect"
)

// waits for Jicofo's session-initiate after a peer joins
func (s *Session) waitForJingle() {
	jSess := s.jSess.Load()
	if jSess == nil {
		return
	}

	stanza, err := jSess.Conn.WaitJingle(s.runCtx)
	if err != nil {
		if s.closed.Load() || s.runCtx.Err() != nil {
			return
		}
		logger.Warnf("jitsi: wait jingle failed: %v", s.withhold(err))
		s.requestReconnect("wait jingle failed: " + s.withhold(err).Error())
		return
	}
	_ = stanza

	s.setupFailed(s.completeJingleSetup(s.runCtx, jSess))
}

func (s *Session) setupFailed(err error) {
	if err == nil || s.closed.Load() {
		return
	}
	if errors.Is(err, errAttemptSuperseded) {
		logger.Debugf("jitsi: jingle setup of a past attempt ended: %v", s.withhold(err))
		return
	}
	logger.Warnf("jitsi: jingle setup failed: %v", s.withhold(err))
	s.requestReconnect("jingle setup failed")
}

func (s *Session) completeJingleSetup(ctx context.Context, jSess *j.Session) error {
	jSess.TakeColibriWS()
	logger.Infof("jitsi: session-initiate received; colibri-ws=%s", colibriText(jSess.ColibriWS))

	needBridge := s.onData != nil || s.onPeerData != nil
	wantVideo := s.shouldRequestVideo()
	sctpBridge := (needBridge || wantVideo) && jSess.ColibriWS == ""
	// the receiver constraints JVB needs before it forwards any video now go
	// with every bridge this session opens; see openBridge

	if (needBridge || wantVideo) && !sctpBridge {
		if err := s.openBridgeWS(ctx, jSess); err != nil {
			return err
		}
	}
	var att *attempt
	if s.shouldNegotiatePC(needBridge) {
		var err error
		if att, err = s.negotiatePC(ctx, jSess, sctpBridge); err != nil {
			return err
		}
	}
	if sctpBridge {
		if err := s.openAttemptBridge(ctx, jSess, att); err != nil {
			return err
		}
	}

	s.goLaunch(s.recvLoop)
	s.goLaunch(func() { s.announceEpoch(needBridge) })
	return nil
}

func (s *Session) announceEpoch(needBridge bool) {
	if !needBridge {
		return
	}
	const (
		interval = 200 * time.Millisecond
		attempts = 25
	)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for range attempts {
		if s.closed.Load() || s.peerEpoch.Load() != 0 {
			return
		}
		if err := s.Send(nil); err != nil {
			logger.Debugf("jitsi: epoch announce failed: %v", s.withhold(err))
		}
		select {
		case <-s.done:
			return
		case <-ticker.C:
		}
	}
}

func (s *Session) shouldNegotiatePC(needBridge bool) bool {
	return needBridge || s.shouldRequestVideo()
}

func (s *Session) shouldRequestVideo() bool {
	return s.WantsVideo()
}

// builds the pion settings shared with the other engines
func newSettingEngine(resolver protect.Lookup, pion engine.PionSession) (webrtc.SettingEngine, error) {
	settings := webrtc.SettingEngine{}
	apply, err := engine.NewPionSettings(pion.Options(engine.PionSettingsOptions{
		Resolver:         resolver,
		LoggerFactory:    logger.NewPionLoggerFactory(),
		IPv4Only:         true,
		DisableMulticast: true,
	}))
	if err != nil {
		return settings, err
	}
	if apply != nil {
		apply(&settings)
	}
	return settings, nil
}

func newConferenceAPI(resolver protect.Lookup, pion engine.PionSession) (*webrtc.API, error) {
	settings, err := newSettingEngine(resolver, pion)
	if err != nil {
		return nil, err
	}
	media := &webrtc.MediaEngine{}
	if err = media.RegisterDefaultCodecs(); err != nil {
		return nil, fmt.Errorf("register codecs: %w", err)
	}
	registry, err := newConferenceInterceptors(media)
	if err != nil {
		return nil, err
	}
	return webrtc.NewAPI(
		webrtc.WithSettingEngine(settings),
		webrtc.WithMediaEngine(media),
		webrtc.WithInterceptorRegistry(registry),
	), nil
}

// what the conference PeerConnection runs. pion's default set stays off
func newConferenceInterceptors(media *webrtc.MediaEngine) (*pioninterceptor.Registry, error) {
	registry := &pioninterceptor.Registry{}
	responder, err := nack.NewResponderInterceptor()
	if err != nil {
		return nil, fmt.Errorf("nack responder: %w", err)
	}
	registry.Add(responder)
	if err = webrtc.ConfigureTWCCSenderWithOptions(media, registry,
		twcc.WithLoggerFactory(logger.NewPionLoggerFactory())); err != nil {
		return nil, fmt.Errorf("transport-cc feedback: %w", err)
	}
	return registry, nil
}

func (s *Session) negotiatePC(ctx context.Context, jSess *j.Session, sctpBridge bool) (*attempt, error) {
	att := s.newAttempt()
	s.cur.Store(att)
	pc, err := s.newConferencePeerConnection(jSess, att)
	if err != nil {
		att.cancel(err)
		return nil, err
	}

	hasLocalTracks, keepaliveTrack, err := s.configureConferenceTracks(pc)
	if err != nil {
		_ = pc.Close()
		att.cancel(err)
		return nil, err
	}
	s.installPeerConnectionHandlers(pc, att)
	if err := s.preparePeerConnection(ctx, jSess, pc, att, sctpBridge, hasLocalTracks); err != nil {
		_ = pc.Close()
		att.cancel(err)
		return nil, err
	}

	s.installPeerConnectionState(pc, att)
	if keepaliveTrack != nil {
		s.goLaunch(func() { s.rtpKeepalive(att.ctx, keepaliveTrack) })
	}
	return att, nil
}

func (s *Session) newConferencePeerConnection(jSess *j.Session, att *attempt) (*webrtc.PeerConnection, error) {
	api, err := newConferenceAPI(s.resolver, s.pion)
	if err != nil {
		return nil, err
	}
	pcConfig := jSess.IceConfig()
	pcConfig.ICEServers = engine.NormaliseICEServers(pcConfig.ICEServers)
	pcConfig, att.host = s.iceConfig(pcConfig)
	pcConfig.SDPSemantics = webrtc.SDPSemanticsPlanB
	pc, err := api.NewPeerConnection(pcConfig)
	if err != nil {
		return nil, fmt.Errorf("new pc: %w", err)
	}
	if _, err := pc.AddTransceiverFromKind(
		webrtc.RTPCodecTypeAudio,
		webrtc.RTPTransceiverInit{Direction: webrtc.RTPTransceiverDirectionRecvonly},
	); err != nil {
		_ = pc.Close()
		return nil, fmt.Errorf("add audio recvonly: %w", err)
	}
	return pc, nil
}

func (s *Session) configureConferenceTracks(
	pc *webrtc.PeerConnection,
) (bool, *webrtc.TrackLocalStaticSample, error) {
	hasLocalTracks, err := s.addVideoTransceivers(pc)
	if err != nil {
		return false, nil, err
	}
	keepaliveTrack, err := s.setupVideoMLine(pc, hasLocalTracks)
	if err != nil {
		return false, nil, err
	}
	return hasLocalTracks, keepaliveTrack, nil
}

func (s *Session) installPeerConnectionHandlers(pc *webrtc.PeerConnection, att *attempt) {
	pc.OnTrack(s.handleRemoteTrack)
	pc.OnConnectionStateChange(func(state webrtc.PeerConnectionState) { s.handleAttemptState(att, state) })
}

func (s *Session) preparePeerConnection(
	ctx context.Context,
	jSess *j.Session,
	pc *webrtc.PeerConnection,
	att *attempt,
	sctpBridge bool,
	hasLocalTracks bool,
) error {
	neg := jSess.Negotiator()
	neg.PC = pc
	s.noteSources(neg.JingleStanza, true)
	neg.OnIceConnectionStateChange = func(state webrtc.ICEConnectionState) { s.onICEState(att, pc, state) }
	s.sctpPending.Store(sctpBridge)

	trickleCtx, trickleCancel := context.WithCancel(ctx)
	s.setTrickleCancel(trickleCancel)
	stanzas := jSess.LowLevel().Stanzas()
	s.goLaunch(func() { s.trickleDrainLoop(trickleCtx, pc, neg, stanzas) })

	if sctpBridge {
		if err := jSess.PrepareBridgeSCTP(pc); err != nil {
			return fmt.Errorf("prepare bridge sctp: %w", err)
		}
	}
	if err := neg.Accept(ctx); err != nil {
		return fmt.Errorf("session-accept: %w", err)
	}
	if hasLocalTracks {
		if err := neg.SendSourceAddFromSDP(pc.LocalDescription().SDP); err != nil {
			logger.Debugf("jitsi: source-add (initial): %v", s.withhold(err))
		}
	}
	return nil
}

func (s *Session) installPeerConnectionState(pc *webrtc.PeerConnection, att *attempt) {
	s.pcMu.Lock()
	s.pc = pc
	if s.pcCancel != nil {
		s.pcCancel()
	}
	s.pcCtx, s.pcCancel = att.ctx, func() { att.cancel(nil) }
	s.pcMu.Unlock()
}

func (s *Session) addVideoTransceivers(pc *webrtc.PeerConnection) (bool, error) {
	var addErr error
	hasLocalTracks := s.RangeVideoTracks(func(track webrtc.TrackLocal, wantsRemote bool) {
		if addErr != nil {
			return
		}
		direction := webrtc.RTPTransceiverDirectionSendonly
		if wantsRemote {
			direction = webrtc.RTPTransceiverDirectionSendrecv
		}
		transceiver, err := pc.AddTransceiverFromTrack(track, webrtc.RTPTransceiverInit{Direction: direction})
		if err != nil {
			addErr = fmt.Errorf("add track: %w", err)
			return
		}
		s.drainSenderRTCP(transceiver.Sender())
	})
	return hasLocalTracks, addErr
}

func (s *Session) setupVideoMLine(
	pc *webrtc.PeerConnection,
	hasLocalTracks bool,
) (*webrtc.TrackLocalStaticSample, error) {
	if !hasLocalTracks {
		return s.addVideoOrKeepaliveTrack(pc)
	}
	return nil, nil
}

func (s *Session) addVideoOrKeepaliveTrack(
	pc *webrtc.PeerConnection,
) (*webrtc.TrackLocalStaticSample, error) {
	if s.wantsVideoReceive() {
		if _, err := pc.AddTransceiverFromKind(
			webrtc.RTPCodecTypeVideo,
			webrtc.RTPTransceiverInit{Direction: webrtc.RTPTransceiverDirectionRecvonly},
		); err != nil {
			return nil, fmt.Errorf("add video recvonly: %w", err)
		}
		return nil, nil
	}
	keepaliveTrack, err := newKeepaliveTrack()
	if err != nil {
		return nil, fmt.Errorf("create keepalive track: %w", err)
	}
	sender, err := pc.AddTrack(keepaliveTrack)
	if err != nil {
		return nil, fmt.Errorf("add keepalive track: %w", err)
	}
	s.drainSenderRTCP(sender)
	return keepaliveTrack, nil
}

// reads and discards the RTCP the bridge sends about one of our tracks
func (s *Session) drainSenderRTCP(sender *webrtc.RTPSender) {
	if sender == nil {
		return
	}
	s.goLaunch(func() { engine.DrainRTCP(sender) })
}

func (s *Session) wantsVideoReceive() bool {
	return s.VideoTrackHandler() != nil
}

func newKeepaliveTrack() (*webrtc.TrackLocalStaticSample, error) {
	track, err := webrtc.NewTrackLocalStaticSample(
		webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypeVP8, ClockRate: 90000},
		randomTrackSuffix(),
		randomTrackSuffix(),
	)
	if err != nil {
		return nil, fmt.Errorf("new keepalive track: %w", err)
	}
	return track, nil
}

func randomTrackSuffix() string {
	var b [6]byte
	if _, err := rand.Read(b[:]); err != nil {
		return strconv.FormatInt(time.Now().UnixNano(), 10)
	}
	return base64.RawURLEncoding.EncodeToString(b[:])
}

func drainTrack(track *webrtc.TrackRemote) {
	buf := make([]byte, 1500)
	for {
		if _, _, err := track.Read(buf); err != nil {
			return
		}
	}
}

// hands the video of the others in the room to the carrier, which knows its
// own frames, and drains every other track the bridge forwards
func (s *Session) handleRemoteTrack(track *webrtc.TrackRemote, recv *webrtc.RTPReceiver) {
	cb := s.VideoTrackHandler()
	if track.Kind() != webrtc.RTPCodecTypeVideo || cb == nil {
		go drainTrack(track)
		return
	}
	if s.isBridgeSSRC(uint32(track.SSRC())) {
		go drainTrack(track)
		return
	}
	cb(track, recv)
}

func (s *Session) handleAttemptState(att *attempt, state webrtc.PeerConnectionState) {
	logger.Debugf("jitsi pc state: %s", state.String())
	if state == webrtc.PeerConnectionStateFailed && !s.closed.Load() {
		s.noteFailedICE(att)
		if s.cur.Load() != att {
			// a replaced attempt's connection has nothing to say about the
			// session's current one
			return
		}
		s.requestReconnect("jitsi peer connection failed")
	}
}

func (s *Session) teardownPC() {
	s.pcMu.Lock()
	oldPC := s.pc
	s.pc = nil
	s.cur.Store(nil)
	pcCancel := s.pcCancel
	s.pcCancel = nil
	s.pcCtx = nil
	trickleCancel := s.trickleCancel
	s.trickleCancel = nil
	s.pcMu.Unlock()
	if pcCancel != nil {
		pcCancel()
	}
	if trickleCancel != nil {
		trickleCancel()
	}
	if oldPC != nil {
		_ = oldPC.Close()
	}
}

func (s *Session) setTrickleCancel(cancel context.CancelFunc) {
	s.pcMu.Lock()
	prev := s.trickleCancel
	s.trickleCancel = cancel
	s.pcMu.Unlock()
	if prev != nil {
		prev()
	}
}
