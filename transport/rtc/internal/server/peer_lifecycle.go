package server

import (
	"sync"

	"github.com/crossloom/crossloom/transport/rtc/internal/transport"
)

// tells the transport that the server's session on peerID has ended, so it can
// release what it keeps for that peer
func (s *Server) retirePeer(peerID string) {
	if lifecycle, ok := s.ln.(transport.PeerLifecycle); ok {
		lifecycle.RetirePeer(peerID)
	}
}

// bounds the fan-out below
const maxParallelPeerCloses = 16

// runs close over every peer of a detached session at once
func (s *Server) closePeers(peers map[string]*peerSession, closeOne func(*peerSession)) {
	if len(peers) == 0 {
		return
	}
	slots := make(chan struct{}, maxParallelPeerCloses)
	var wg sync.WaitGroup
	for _, peer := range peers {
		wg.Add(1)
		go func(peer *peerSession) {
			defer wg.Done()
			slots <- struct{}{}
			defer func() { <-slots }()
			closeOne(peer)
		}(peer)
	}
	wg.Wait()
}
