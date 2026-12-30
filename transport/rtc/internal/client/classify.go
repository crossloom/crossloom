package client

import (
	"errors"
	"fmt"
	"strings"

	"github.com/crossloom/crossloom/transport/rtc/internal/handshake"
	"github.com/crossloom/crossloom/transport/rtc/internal/muxconn"
	"github.com/crossloom/crossloom/transport/rtc/internal/transport"
)

// errors a failed handshake is classified into, so an app can tell the user
// what to do rather than that a timeout happened
var (
	ErrPeerProtocolMismatch = errors.New("peer speaks an incompatible olcrtc protocol")
	ErrKeyMismatch          = errors.New("key does not match the peer")
	ErrPeerSilent           = errors.New("peer did not answer the handshake")
	ErrNoPeer               = errors.New("no peer in room")
)

const rejectVersionReason = "protocol version mismatch"

// wraps a handshake error with what the conns and the transport saw while it
// ran
func (c *Client) classifyHandshakeFailure(err error, conns ...*muxconn.Conn) error {
	if errors.Is(err, handshake.ErrProtocolVersion) {
		return fmt.Errorf("%w: %w", ErrPeerProtocolMismatch, err)
	}
	if errors.Is(err, handshake.ErrServerUnproven) {
		return err
	}
	if errors.Is(err, handshake.ErrRejected) {
		if strings.Contains(err.Error(), rejectVersionReason) {
			return fmt.Errorf("%w: %w", ErrPeerProtocolMismatch, err)
		}
		return err
	}
	var stats muxconn.DecryptStats
	for _, conn := range conns {
		if conn == nil {
			continue
		}
		s := conn.DecryptStats()
		stats.BadMagic += s.BadMagic
		stats.AuthFailed += s.AuthFailed
	}
	switch {
	case stats.BadMagic > 0:
		return fmt.Errorf("%w: %w", ErrPeerProtocolMismatch, err)
	case stats.AuthFailed > 0:
		return fmt.Errorf("%w: %w", ErrKeyMismatch, err)
	}
	observer, ok := c.ln.(transport.PeerObserver)
	if !ok {
		return err
	}
	if observer.PeerSeen() {
		return fmt.Errorf("%w: %w", ErrPeerSilent, err)
	}
	return fmt.Errorf("%w: %w", ErrNoPeer, err)
}
