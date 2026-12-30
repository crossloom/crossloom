package vp8channel

// control-plane implementation: transport.ControlPlane for the single-peer
// (client) side and transport.PeerControlPlane for the multi-peer (server) side

func (p *streamTransport) ControlSend(data []byte) error {
	return p.sendVia(p.control.get(), data)
}

// sends data on the per-peer control KCP for peerID. Implements
// transport.PeerControlPlane
func (p *streamTransport) ControlSendTo(peerID string, data []byte) error {
	return p.sendToPeer(peerID, data, p.peerControlForSend)
}

// returns the control KCP of a known peer
func (p *streamTransport) peerControlForSend(epoch uint32) *kcpRuntime {
	sess := p.peers.lookup(epoch)
	if sess == nil {
		return nil
	}
	sess.claim()

	return p.controlOf(sess)
}

func (p *streamTransport) SetControlOnData(cb func([]byte)) {
	p.onControlData.Store(&cb)
}

func (p *streamTransport) SetControlOnPeerData(cb func(peerID string, data []byte)) {
	p.onPeerControlData.Store(&cb)
}

// reports whether the control-plane is ready to send
func (p *streamTransport) ControlCanSend() bool {
	return p.ready(p.control.get(), p.stream.SubscriberCanSend)
}

// reports whether the per-peer control KCP for peerID is ready
func (p *streamTransport) ControlPeerCanSend(peerID string) bool {
	epoch, err := parsePeerID(peerID)
	if err != nil {
		return false
	}

	sess := p.peers.lookup(epoch)
	if sess == nil {
		return false
	}

	return p.ready(sess.controlRuntime(), p.stream.SubscriberCanSend)
}

// dispatches a control message received on the singleton control KCP. It reads
// the callback on every frame so SetControlOnData can replace it without
// restarting the session
func (p *streamTransport) deliverControlData(data []byte) {
	if cb := p.onControlData.Load(); cb != nil && *cb != nil {
		(*cb)(data)
	}
}

// dispatches a control message received on a per-peer control KCP
func (p *streamTransport) deliverPeerControlData(peerID string, data []byte) {
	if cb := p.onPeerControlData.Load(); cb != nil && *cb != nil {
		(*cb)(peerID, data)
	}
}

func (p *streamTransport) handleControlFrame(src, dst uint32, kcpPayload []byte) {
	if len(kcpPayload) == 0 {
		return // control keepalive, nothing to deliver
	}

	// multi-peer mode: route by data epoch (src &^ controlEpochFlag)
	if p.serverMode {
		deliverKCPPayload(p.peerControlFor(src&^controlEpochFlag), kcpPayload)
		return
	}

	// single-peer mode (client): only accept control frames addressed
	// specifically to our control epoch
	if dst != p.controlEpochValue() {
		return
	}

	deliverKCPPayload(p.control.get(), kcpPayload)
}
