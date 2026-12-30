// pKey ring reload
package server

import (
	"context"
	"fmt"
	"strconv"

	"github.com/crossloom/crossloom/transport/rtc/internal/crypto"
	"github.com/crossloom/crossloom/transport/rtc/internal/logger"
	"github.com/crossloom/crossloom/transport/rtc/internal/muxconn"
)

// the reason a session is closed with when a reload took its key out of the
// ring
const closeKeyRemoved = "key removed"

type keyReload struct {
	keys    int // keys in the new ring
	added   int // keys the old ring did not hold
	removed int // keys the new ring does not hold
	closed  int // sessions closed because their key left
}

// swaps the ring for the one read returns, and closes the sessions whose key is
// not in it
func (s *Server) reloadKeys(ctx context.Context, keysHex []string) (keyReload, error) {
	s.reloadMu.Lock()
	defer s.reloadMu.Unlock()
	prev := s.ring.Ring()
	next, err := prev.Reload(keysHex, crypto.Server)
	if err != nil {
		return keyReload{}, fmt.Errorf("build key ring: %w", err)
	}
	// from the swap on, every pairing is tried against next
	s.ring.Swap(next)
	res := keyReload{keys: next.Len(), added: countUnheld(next, prev), removed: countUnheld(prev, next)}
	res.closed = s.closeRemoved(ctx, next)
	logger.Infof("key ring reloaded: %s (added %d, removed %d), closed %s",
		plural(res.keys, "key"), res.added, res.removed, plural(res.closed, "peer"))
	return res, nil
}

// closes every session pinned to a key ring does not hold, and returns how many
func (s *Server) closeRemoved(ctx context.Context, ring *crypto.KeyRing) int {
	gone := make(map[string]*peerSession)
	s.sessMu.RLock()
	for id, peer := range s.peerSessions {
		if pinnedOutside(peer.group, ring) {
			gone[id] = peer
		}
	}
	single, session := s.group, s.session
	s.sessMu.RUnlock()

	s.closePeers(gone, func(peer *peerSession) {
		s.removePeer(peer, closeKeyRemoved)
		s.closePeerUDPFlows(peer.peerID)
	})
	closed := len(gone)
	if pinnedOutside(single, ring) {
		s.reinstallSessionFor(ctx, session, closeKeyRemoved)
		closed++
	}
	return closed
}

// reports whether g is pinned to a key set ring does not hold
func pinnedOutside(g *muxconn.PinGroup, ring *crypto.KeyRing) bool {
	if g == nil {
		return false
	}
	entry := g.Pinned()
	return entry != nil && !ring.Holds(entry.Keys)
}

// counts the entries of ring whose key set other does not hold
func countUnheld(ring, other *crypto.KeyRing) int {
	n := 0
	for _, entry := range ring.Entries() {
		if !other.Holds(entry.Keys) {
			n++
		}
	}
	return n
}

func plural(n int, word string) string {
	if n == 1 {
		return "1 " + word
	}
	return strconv.Itoa(n) + " " + word + "s"
}
