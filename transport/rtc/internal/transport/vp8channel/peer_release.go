package vp8channel

import "github.com/crossloom/crossloom/transport/rtc/internal/logger"

func (p *streamTransport) RetirePeer(peerID string) {
	epoch, err := parsePeerID(peerID)
	if err != nil {
		return
	}
	sess := p.peers.lookup(epoch)
	if sess == nil {
		return
	}
	sess.retired.Store(true)
	if p.peers.releaseIdle(sess, retiredPeerIdle) {
		logger.Infof("vp8channel: peer session ended, releasing epoch=0x%08x", epoch)
	}
}

func (r *kcpRuntime) abortPeer() {
	_ = r.conn.Close()
	r.close()
}
