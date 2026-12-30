package salutejazz

import (
	"github.com/crossloom/crossloom/transport/rtc/internal/engine"
	"github.com/crossloom/crossloom/transport/rtc/internal/engine/lkdata"
)

// the data plane is internal/engine/lkdata, embedded in Session

// the capability interfaces the transport layer type-asserts on
var (
	_ engine.Session             = (*Session)(nil)
	_ engine.PeerSession         = (*Session)(nil)
	_ engine.DatagramSession     = (*Session)(nil)
	_ engine.PeerDatagramSession = (*Session)(nil)
	_ engine.PeerReadySession    = (*Session)(nil)
	_ engine.PeerIdentity        = (*Session)(nil)
	_ engine.PeerResetter        = (*Session)(nil)
	_ engine.PeerRetirer         = (*Session)(nil)
)

// sets the data half up over the live attempt
func (s *Session) initLanes(cfg engine.Config) {
	s.Init(lkdata.Config{
		Prefix:              "salutejazz",
		ErrClosed:           ErrSessionClosed,
		ErrNoChannel:        ErrNoDataChannel,
		ErrEnded:            ErrDestinationEnded,
		Closing:             s.closeCh,
		SubscriberConnected: s.subscriberConnected,
		OnData:              cfg.OnData,
		OnDatagram:          cfg.OnDatagram,
		OnPeerData:          cfg.OnPeerData,
		OnPeerDatagram:      cfg.OnPeerDatagram,
	}, s.plane, s.closed.Load)
}

func (s *Session) plane() *lkdata.Plane {
	if gen := s.current(); gen != nil {
		return gen.plane
	}
	return nil
}
