package jitsi

import "time"

const (
	// how often a client looks for its server in the room
	presencePoll = time.Second
	// how many polls in a row the server must be missing before the client
	// takes it for gone
	presenceGoneAfter = 2
)

// the endpoints in the room: the test stub when one is set, else the live
// session's
func (s *Session) occupantList() ([]string, bool) {
	if s.occupants != nil {
		return s.occupants(), true
	}
	jSess := s.jSess.Load()
	if jSess == nil || jSess.Conn == nil {
		return nil, false
	}
	return jSess.Endpoints(), true
}

// rejoins as soon as the latched server has left the room, instead of waiting
// for a liveness timeout
func (s *Session) watchPeerPresence() {
	if s.onPeerData != nil {
		return
	}
	every := s.presenceEvery
	if every <= 0 {
		every = presencePoll
	}
	ticker := time.NewTicker(every)
	defer ticker.Stop()
	absent := 0
	for {
		select {
		case <-s.done:
			return
		case <-ticker.C:
		}
		if !s.serverMissing() {
			absent = 0
			continue
		}
		absent++
		if absent < presenceGoneAfter {
			continue
		}
		absent = 0
		s.peerEndpoint.Store(nil)
		s.requestReconnect("the peer left the room")
	}
}

// reports whether the room, as it can be read now, lacks the latched server
// after having named it
func (s *Session) serverMissing() bool {
	if !s.bridgeReady.Load() {
		return false
	}
	latched := s.peerEndpoint.Load()
	if latched == nil {
		return false
	}
	occupants, ok := s.occupantList()
	if !ok {
		return false
	}
	for _, endpoint := range occupants {
		if endpointName(endpoint) == *latched {
			s.peerEndpointListed.Store(latched)
			return false
		}
	}
	// the library keeps an occupant only when its address starts with the
	// room's name exactly as the session holds it
	return s.peerEndpointListed.Load() == latched
}
