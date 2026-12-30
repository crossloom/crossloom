package lk

import (
	"sync"

	"github.com/pion/webrtc/v4"
)

// peer is one of the two connections with its negotiation: we offer on the
// publisher, the server does on the subscriber
type peer struct {
	pc   *webrtc.PeerConnection
	send func(webrtc.SessionDescription)

	mu      sync.Mutex
	offered bool
	again   bool // offer when the answer is here
	restart bool // offer with an ice restart when gathering is over
	early   []webrtc.ICECandidateInit
	late    *webrtc.SessionDescription // an offer that came during gathering
}

func (p *peer) up() bool {
	s := p.pc.ICEConnectionState()
	return s == webrtc.ICEConnectionStateConnected || s == webrtc.ICEConnectionStateCompleted
}

func (p *peer) used() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.offered
}

func (p *peer) offer(restart bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.offerLocked(restart)
}

func (p *peer) offerLocked(restart bool) {
	if restart && p.pc.ICEGatheringState() == webrtc.ICEGatheringStateGathering {
		p.restart = true
		return
	}
	if p.pc.SignalingState() == webrtc.SignalingStateHaveLocalOffer {
		if !restart {
			p.again = true
			return
		}
		// the answer to the old offer is lost with the old signalling
		if sd := p.pc.CurrentRemoteDescription(); sd != nil {
			if p.pc.SetRemoteDescription(*sd) != nil {
				return
			}
		}
	}
	sd, err := p.pc.CreateOffer(&webrtc.OfferOptions{ICERestart: restart})
	if err != nil || p.pc.SetLocalDescription(sd) != nil {
		return
	}
	p.offered, p.restart = true, false
	p.send(sd)
}

func (p *peer) gathered() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.restart {
		p.offerLocked(true)
	} else if sd := p.late; sd != nil {
		p.late = nil
		p.remoteLocked(*sd)
	}
}

func (p *peer) remote(sd webrtc.SessionDescription) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.remoteLocked(sd)
}

func (p *peer) remoteLocked(sd webrtc.SessionDescription) {
	if sd.Type == webrtc.SDPTypeOffer && p.pc.RemoteDescription() != nil &&
		p.pc.ICEGatheringState() == webrtc.ICEGatheringStateGathering {
		// pion can not restart ice while it gathers
		p.late = &sd
		return
	}
	if p.pc.SetRemoteDescription(sd) != nil {
		return
	}
	for _, c := range p.early {
		_ = p.pc.AddICECandidate(c)
	}
	p.early = nil
	if sd.Type == webrtc.SDPTypeOffer {
		answer, err := p.pc.CreateAnswer(nil)
		if err == nil && p.pc.SetLocalDescription(answer) == nil {
			p.send(answer)
		}
	} else if p.again {
		p.again = false
		p.offerLocked(false)
	}
}

func (p *peer) candidate(c webrtc.ICECandidateInit) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.pc.RemoteDescription() == nil || p.late != nil {
		p.early = append(p.early, c)
		return
	}
	_ = p.pc.AddICECandidate(c)
}
