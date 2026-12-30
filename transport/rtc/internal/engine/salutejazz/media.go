package salutejazz

import (
	"fmt"
	"strings"
	"time"

	"github.com/pion/interceptor"
	"github.com/pion/webrtc/v4"

	"github.com/crossloom/crossloom/transport/rtc/internal/engine"
	"github.com/crossloom/crossloom/transport/rtc/internal/engine/lkdata"
	"github.com/crossloom/crossloom/transport/rtc/internal/logger"
	"github.com/crossloom/crossloom/transport/rtc/internal/protect"
)

// builds a pion API with IPv4-only ICE and default interceptors, over the
// host's protected networking
func newWebRTCAPI(resolver protect.Lookup, pion engine.PionSession) (*webrtc.API, error) {
	settingEngine := webrtc.SettingEngine{}
	apply, err := engine.NewPionSettings(pion.Options(engine.PionSettingsOptions{
		Resolver:         resolver,
		LoggerFactory:    logger.NewPionLoggerFactory(),
		IPv4Only:         true,
		ProxyDialer:      true,
		DisableMulticast: true,
	}))
	if err != nil {
		return nil, err
	}
	if apply != nil {
		apply(&settingEngine)
	}

	mediaEngine := &webrtc.MediaEngine{}
	if err := mediaEngine.RegisterDefaultCodecs(); err != nil {
		return nil, fmt.Errorf("salutejazz register codecs: %w", err)
	}
	registry := &interceptor.Registry{}
	if err := webrtc.RegisterDefaultInterceptorsWithOptions(
		mediaEngine, registry, engine.DefaultInterceptorOptions()...,
	); err != nil {
		return nil, fmt.Errorf("salutejazz register interceptors: %w", err)
	}
	return webrtc.NewAPI(
		webrtc.WithSettingEngine(settingEngine),
		webrtc.WithMediaEngine(mediaEngine),
		webrtc.WithInterceptorRegistry(registry),
	), nil
}

// builds one peer connection on the ICE servers rtc:config advertised,
// trickling its candidates under the target it belongs to
func (s *Session) newPeerConnection(gen *generation, target string) (*webrtc.PeerConnection, error) {
	pc, err := gen.api.NewPeerConnection(webrtc.Configuration{
		ICEServers:   gen.iceServersSnapshot(),
		SDPSemantics: webrtc.SDPSemanticsUnifiedPlan,
	})
	if err != nil {
		return nil, fmt.Errorf("salutejazz new %s peer connection: %w", target, err)
	}
	pc.OnICECandidate(func(candidate *webrtc.ICECandidate) {
		if candidate == nil {
			return
		}
		// a candidate is gathered once the description it belongs to is set
		if err := s.sendICE(gen, target, localICEUfrag(pc), candidate.ToJSON()); err != nil {
			logger.Debugf("salutejazz: %s candidate: %v", target, err)
		}
	})
	pc.OnConnectionStateChange(func(state webrtc.PeerConnectionState) {
		s.onPeerConnectionState(gen, target, state)
	})
	return pc, nil
}

func (s *Session) onPeerConnectionState(gen *generation, target string, state webrtc.PeerConnectionState) {
	logger.Debugf("salutejazz: %s peer connection %s", target, state)
	connected := state == webrtc.PeerConnectionStateConnected
	if target == targetPublisher {
		gen.pubConnected.Store(connected)
	} else {
		gen.subConnected.Store(connected)
	}
	if state == webrtc.PeerConnectionStateFailed && !s.closed.Load() && gen == s.current() {
		logger.Warnf("salutejazz: %s peer connection failed", target)
		s.queueReconnect()
	}
}

// answers the SFU's offer on the subscriber peer connection
func (s *Session) handleOffer(gen *generation, desc *sdpDescription) error {
	if desc == nil {
		return ErrNoDescription
	}
	pc := gen.subPC.Load()
	if pc == nil {
		var err error
		pc, err = s.newPeerConnection(gen, targetSubscriber)
		if err != nil {
			return err
		}
		pc.OnDataChannel(func(dc *webrtc.DataChannel) { s.wireChannel(gen, dc, false) })
		if !gen.publishPC(targetSubscriber, pc) {
			return ErrSessionClosed
		}
	}
	if err := pc.SetRemoteDescription(webrtc.SessionDescription{
		Type: webrtc.SDPTypeOffer, SDP: desc.SDP,
	}); err != nil {
		return fmt.Errorf("salutejazz subscriber remote description: %w", err)
	}
	gen.drainICE(targetSubscriber)

	answer, err := pc.CreateAnswer(nil)
	if err != nil {
		return fmt.Errorf("salutejazz create answer: %w", err)
	}
	if err := pc.SetLocalDescription(answer); err != nil {
		return fmt.Errorf("salutejazz subscriber local description: %w", err)
	}
	return s.sendMedia(gen, mediaIn{
		Method:      methodAnswer,
		Description: &sdpOut{SDP: answer.SDP, Type: sdpTypeAnswer},
	})
}

// offers the publisher peer connection once the SFU's own channels are up, the
// order the official client was measured in
func (s *Session) negotiate(gen *generation) {
	select {
	case <-gen.subReady:
	case <-gen.done:
		return
	case <-s.closeCh:
		return
	}
	if err := s.startPublisher(gen); err != nil {
		logger.Warnf("salutejazz: publisher negotiation: %v", err)
		s.reconnectAttempt(gen)
	}
}

// offers the peer connection this session sends on
func (s *Session) startPublisher(gen *generation) error {
	pc, err := s.newPeerConnection(gen, targetPublisher)
	if err != nil {
		return err
	}
	if !gen.publishPC(targetPublisher, pc) {
		return ErrSessionClosed
	}

	ordered := true
	reliable, err := pc.CreateDataChannel(lkdata.LabelReliable, &webrtc.DataChannelInit{Ordered: &ordered})
	if err != nil {
		return fmt.Errorf("salutejazz create %s channel: %w", lkdata.LabelReliable, err)
	}
	s.wireChannel(gen, reliable, true)

	var noRetransmits uint16
	lossy, err := pc.CreateDataChannel(lkdata.LabelLossy, &webrtc.DataChannelInit{
		Ordered: &ordered, MaxRetransmits: &noRetransmits,
	})
	if err != nil {
		return fmt.Errorf("salutejazz create %s channel: %w", lkdata.LabelLossy, err)
	}
	s.wireChannel(gen, lossy, true)

	offer, err := pc.CreateOffer(nil)
	if err != nil {
		return fmt.Errorf("salutejazz create offer: %w", err)
	}
	if err := pc.SetLocalDescription(offer); err != nil {
		return fmt.Errorf("salutejazz publisher local description: %w", err)
	}
	if err := s.sendMedia(gen, mediaIn{
		Method:      methodOffer,
		Description: &sdpOut{SDP: offer.SDP, Type: sdpTypeOffer},
	}); err != nil {
		return err
	}
	return s.awaitPublisherAnswer(gen, pc)
}

func (s *Session) awaitPublisherAnswer(gen *generation, pc *webrtc.PeerConnection) error {
	timer := time.NewTimer(answerTimeout)
	defer timer.Stop()
	select {
	case sdp := <-gen.answer:
		if err := pc.SetRemoteDescription(webrtc.SessionDescription{
			Type: webrtc.SDPTypeAnswer, SDP: sdp,
		}); err != nil {
			return fmt.Errorf("salutejazz publisher remote description: %w", err)
		}
		gen.drainICE(targetPublisher)
		return nil
	case <-gen.done:
		return ErrSessionClosed
	case <-timer.C:
		return ErrNoAnswer
	}
}

// publishes one data channel on the session and reports the lane as ready once
// the reliable one opens
func (s *Session) wireChannel(gen *generation, dc *webrtc.DataChannel, publisher bool) {
	label := dc.Label()
	if label != lkdata.LabelReliable && label != lkdata.LabelLossy {
		logger.Debugf("salutejazz: unexpected channel %q", label)
		return
	}
	s.Wire(gen.plane, publisher, label == lkdata.LabelReliable, dc)
	dc.OnOpen(func() {
		logger.Debugf("salutejazz: channel %q open (publisher=%v)", label, publisher)
		if label != lkdata.LabelReliable {
			return
		}
		if publisher {
			engine.CloseSignal(gen.pubReady)
			return
		}
		engine.CloseSignal(gen.subReady)
	})
}

// trickles one local candidate, one candidate per frame as the web client sends
// them
func (s *Session) sendICE(gen *generation, target, ufrag string, candidate webrtc.ICECandidateInit) error {
	mid := "0"
	if candidate.SDPMid != nil && *candidate.SDPMid != "" {
		mid = *candidate.SDPMid
	}
	var index uint16
	if candidate.SDPMLineIndex != nil {
		index = *candidate.SDPMLineIndex
	}
	out := iceCandidate{
		Candidate:     candidate.Candidate,
		SDPMid:        &mid,
		SDPMLineIndex: &index,
		Target:        target,
	}
	if ufrag == "" && candidate.UsernameFragment != nil {
		ufrag = *candidate.UsernameFragment
	}
	if ufrag != "" {
		out.UsernameFragment = &ufrag
	}
	return s.sendMedia(gen, mediaIn{Method: methodICE, Candidates: []iceCandidate{out}})
}

// the ICE username fragment one peer connection gathers under. pion leaves it
// out of ICECandidate.ToJSON
func localICEUfrag(pc *webrtc.PeerConnection) string {
	if pc == nil {
		return ""
	}
	desc := pc.LocalDescription()
	if desc == nil {
		return ""
	}
	return ufragFromSDP(desc.SDP)
}

func ufragFromSDP(sdp string) string {
	for line := range strings.Lines(sdp) {
		if rest, found := strings.CutPrefix(strings.TrimSpace(line), "a=ice-ufrag:"); found {
			return strings.TrimSpace(rest)
		}
	}
	return ""
}

func (s *Session) addRemoteICE(gen *generation, candidates []iceCandidate) {
	for _, candidate := range candidates {
		target := candidate.Target
		if target == "" {
			target = targetSubscriber
		}
		if err := gen.addICE(target, candidate.toInit()); err != nil {
			logger.Debugf("salutejazz: %s candidate: %v", target, err)
		}
	}
}

func (c iceCandidate) toInit() webrtc.ICECandidateInit {
	mid := "0"
	if c.SDPMid != nil && *c.SDPMid != "" {
		mid = *c.SDPMid
	}
	var index uint16
	if c.SDPMLineIndex != nil {
		index = *c.SDPMLineIndex
	}
	init := webrtc.ICECandidateInit{Candidate: c.Candidate, SDPMid: &mid, SDPMLineIndex: &index}
	if c.UsernameFragment != nil && *c.UsernameFragment != "" {
		init.UsernameFragment = c.UsernameFragment
	}
	return init
}

// stores what rtc:config advertised, normalised the way every engine here
// normalises an ICE server list
func (g *generation) applyICEConfig(config *rtcConfiguration) {
	if config == nil {
		return
	}
	servers := make([]webrtc.ICEServer, 0, len(config.ICEServers))
	for _, srv := range config.ICEServers {
		servers = append(servers, webrtc.ICEServer{
			URLs:           srv.URLs,
			Username:       srv.Username,
			Credential:     srv.Credential,
			CredentialType: webrtc.ICECredentialTypePassword,
		})
	}
	normalised := engine.NormaliseICEServers(servers)
	g.iceMu.Lock()
	g.servers = normalised
	g.iceMu.Unlock()
}

func (g *generation) iceServersSnapshot() []webrtc.ICEServer {
	g.iceMu.Lock()
	defer g.iceMu.Unlock()
	return append([]webrtc.ICEServer(nil), g.servers...)
}

// applies one remote candidate, or queues it when the peer connection it
// belongs to has no remote description yet
func (g *generation) addICE(target string, candidate webrtc.ICECandidateInit) error {
	g.iceMu.Lock()
	defer g.iceMu.Unlock()
	pc := g.peerConnection(target)
	if pc == nil || pc.RemoteDescription() == nil {
		g.pending[target] = append(g.pending[target], candidate)
		return nil
	}
	if err := pc.AddICECandidate(candidate); err != nil {
		return fmt.Errorf("salutejazz add candidate: %w", err)
	}
	return nil
}

// applies what was queued for a target, once its peer connection has a remote
// description
func (g *generation) drainICE(target string) {
	g.iceMu.Lock()
	defer g.iceMu.Unlock()
	pc := g.peerConnection(target)
	queued := g.pending[target]
	g.pending[target] = nil
	if pc == nil {
		return
	}
	for _, candidate := range queued {
		if err := pc.AddICECandidate(candidate); err != nil {
			logger.Debugf("salutejazz: queued %s candidate: %v", target, err)
		}
	}
}

func (g *generation) peerConnection(target string) *webrtc.PeerConnection {
	if target == targetPublisher {
		return g.pubPC.Load()
	}
	return g.subPC.Load()
}
