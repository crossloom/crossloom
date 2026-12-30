package vp8channel

import (
	"time"

	"github.com/crossloom/crossloom/transport/rtc/internal/logger"
)

// parses the epoch header and delivers the KCP payload to the plane it belongs
// to
func (p *streamTransport) handleIncomingFrame(frame []byte) {
	frameToken, src, dst, ok := parseEpochHeader(frame)
	if !ok {
		logger.Debugf("vp8channel: incoming frame bad header len=%d", len(frame))
		return
	}
	if frameToken != p.bindingToken {
		logger.Debugf("vp8channel: incoming frame token mismatch got=0x%08x want=0x%08x", frameToken, p.bindingToken)
		return
	}
	kcpPayload := frame[epochHdrLen:]
	if src == p.localEpochValue() || src == (p.localEpochValue()|controlEpochFlag) {
		return // own loopback (data or control)
	}
	p.peerSeen.Store(true)
	// drop frames addressed to a different participant. dst==0 broadcasts are
	// always accepted (bootstrap before the sender learns our epoch)
	if !p.acceptsDst(dst) {
		return
	}

	// control-plane frames have the high bit set in the src epoch field
	if src&controlEpochFlag != 0 {
		p.handleControlFrame(src, dst, kcpPayload)
		return
	}
	if packets, ok := splitDatagramBatchPayload(kcpPayload); ok {
		p.handleDatagramBatchFrame(src, packets)
		return
	}
	if payload, ok := splitDatagramPayload(kcpPayload); ok {
		p.handleDatagramFrame(src, payload)
		return
	}

	if p.serverMode {
		p.handlePeerFrame(src, kcpPayload)
		return
	}

	p.handleSinglePeerData(src, kcpPayload)
}

// reports whether a frame addressed to dst is for us. dst==0 is a broadcast
// (accepted by everyone, used before the sender has learned our epoch)
func (p *streamTransport) acceptsDst(dst uint32) bool {
	if dst == 0 {
		return true
	}
	le := p.localEpochValue()
	return dst == le || dst == (le|controlEpochFlag)
}

// delivers only frames from the peer authenticated by the encrypted handshake
func (p *streamTransport) handleSinglePeerData(src uint32, kcpPayload []byte) {
	switch {
	case !p.peerConfirmed.Load():
		return
	case src != p.peerEpoch.Load():
		p.maybePeerRestart(src)
		return
	default:
		p.lastPeerFrameNano.Store(time.Now().UnixNano())
	}

	if len(kcpPayload) == 0 {
		return
	}
	deliverKCPPayload(p.data.get(), kcpPayload)
}

// reads a frame from a non-latched epoch as a possible server restart and
// rebuilds the provider, at most once per restart
func (p *streamTransport) maybePeerRestart(src uint32) {
	if !p.linkUnhealthy.Load() {
		return // no corroboration from our own control plane: room churn
	}
	if p.peerRestartGrace <= 0 {
		return
	}
	last := p.lastPeerFrameNano.Load()
	if last == 0 || time.Since(time.Unix(0, last)) < p.peerRestartGrace {
		return
	}
	if !p.peerRestarting.CompareAndSwap(false, true) {
		return // a rebuild is already in flight
	}
	logger.Infof("vp8channel: peer restart detected old=0x%08x new=0x%08x - rebuilding provider",
		p.peerEpoch.Load(), src)
	go p.stream.Reconnect("peer restart")
}

// routes incoming KCP data to a per-peer KCP runtime, creating one on demand
func (p *streamTransport) handlePeerFrame(peerEpoch uint32, kcpPayload []byte) {
	// registering the peer even for an empty keepalive is what refreshes its
	// idle timer, so a quiet-but-live client is not swept away
	sess := p.peerSessionFor(peerEpoch)
	if sess == nil || len(kcpPayload) == 0 {
		return
	}

	deliverKCPPayload(sess.data, kcpPayload)
}
