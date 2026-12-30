package transport

// implemented by transports that keep per-peer state of their own under the
// server's peer sessions
type PeerLifecycle interface {
	RetirePeer(peerID string)
}
