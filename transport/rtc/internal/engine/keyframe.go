package engine

import (
	"sync/atomic"

	"github.com/pion/rtcp"
	"github.com/pion/webrtc/v4"
)

// hands the keyframe requests of a relay to the transport. engines embed it to
// be a KeyframeRequestSource
type KeyframeRequests struct {
	handler atomic.Pointer[func()]
}

func (k *KeyframeRequests) SetKeyframeRequestHandler(cb func()) {
	if cb == nil {
		k.handler.Store(nil)
		return
	}
	k.handler.Store(&cb)
}

func (k *KeyframeRequests) RequestKeyframe() {
	if cb := k.handler.Load(); cb != nil {
		(*cb)()
	}
}

// reads what the relay says about a published track until the sender closes
func (k *KeyframeRequests) ReadRTCP(sender *webrtc.RTPSender) {
	for {
		packets, _, err := sender.ReadRTCP()
		if err != nil {
			return
		}
		for _, packet := range packets {
			switch packet.(type) {
			case *rtcp.PictureLossIndication, *rtcp.FullIntraRequest:
				k.RequestKeyframe()
			}
		}
	}
}
