package jitsi

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"fmt"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/crossloom/crossloom/transport/rtc/internal/engine"
	"github.com/crossloom/crossloom/transport/rtc/internal/logger"
)

const reconnectGrace = 20 * time.Second

var fallbackEpoch atomic.Uint32

func randomEpoch() uint32 {
	var b [4]byte
	if _, err := rand.Read(b[:]); err != nil {
		v := fallbackEpoch.Add(1)
		if v == 0 {
			return fallbackEpoch.Add(1)
		}
		return v
	}
	v := binary.BigEndian.Uint32(b[:])
	if v == 0 {
		return 1
	}
	return v
}

func (s *Session) encodeBridgeFrame(data []byte, peerID string) ([]byte, error) {
	if s.sequenced {
		// sequence 0 here: sendBridgeFrame numbers the frame when it goes out
		return encodeSeqFrame(seqFrame{
			kind: seqKindData, senderEpoch: s.localEpoch.Load(), receiverEpoch: s.peerEpochFor(peerID), body: data,
		})
	}
	const epochHeaderLen = 8
	if len(data)+len(bridgeMagic)+epochHeaderLen > bridgeMaxMessageSize {
		return nil, ErrSendTooLarge
	}
	framed := make([]byte, len(bridgeMagic)+epochHeaderLen+len(data))
	copy(framed, bridgeMagic[:])
	off := len(bridgeMagic)
	binary.BigEndian.PutUint32(framed[off:off+4], s.localEpoch.Load())
	binary.BigEndian.PutUint32(framed[off+4:off+epochHeaderLen], s.peerEpochFor(peerID))
	copy(framed[off+epochHeaderLen:], data)
	return framed, nil
}

func (s *Session) peerEpochFor(peerID string) uint32 {
	if peerID == "" || s.onPeerData == nil {
		return s.peerEpoch.Load()
	}
	s.peerEpochMu.Lock()
	defer s.peerEpochMu.Unlock()
	return s.peerEpochs[peerID]
}

func (s *Session) outboundFrameCurrent(frame []byte) bool {
	const epochHeaderLen = 8
	if len(frame) < len(bridgeMagic)+epochHeaderLen {
		return false
	}
	off := len(bridgeMagic)
	return binary.BigEndian.Uint32(frame[off:off+4]) == s.localEpoch.Load()
}

type epochFrame struct {
	senderEpoch   uint32
	receiverEpoch uint32
	body          []byte
}

// validates the epoch header shared by broadcast and per-peer receive paths
func (s *Session) parseEpochFrame(payload []byte, headerLen int) (epochFrame, bool) {
	const off = 4
	if len(payload) < headerLen {
		return epochFrame{}, false
	}
	local := s.localEpoch.Load()
	frame := epochFrame{
		senderEpoch:   binary.BigEndian.Uint32(payload[off : off+4]),
		receiverEpoch: binary.BigEndian.Uint32(payload[off+4 : off+8]),
		body:          payload[headerLen:],
	}
	if frame.senderEpoch == 0 || frame.senderEpoch == local {
		return epochFrame{}, false
	}
	if frame.receiverEpoch != 0 && frame.receiverEpoch != local {
		logger.Debugf("jitsi: drop stale bridge frame peerEpoch=0x%08x localEpoch=0x%08x",
			frame.receiverEpoch, local)
		return epochFrame{}, false
	}
	return frame, true
}

// caps the per-endpoint epoch table
const maxPeerEpochs = 256

func (s *Session) acceptPeerEpochFrame(from string, payload []byte) ([]byte, bool) {
	frame, ok := s.parseEpochFrame(payload, s.frameHeaderLen())
	if !ok {
		return nil, false
	}
	senderEpoch := frame.senderEpoch
	s.peerEpochMu.Lock()
	prev, known := s.peerEpochs[from]
	switch {
	case known:
		if prev != senderEpoch {
			s.peerEpochs[from] = senderEpoch
		}
	case len(s.peerEpochs) < maxPeerEpochs:
		s.peerEpochs[from] = senderEpoch
	}
	s.peerEpochMu.Unlock()
	return frame.body, true
}

func (s *Session) acceptEpochFrame(payload []byte) ([]byte, bool) {
	frame, ok := s.parseEpochFrame(payload, s.frameHeaderLen())
	if !ok {
		return nil, false
	}
	senderEpoch, receiverEpoch := frame.senderEpoch, frame.receiverEpoch

	if s.requireTargetedPeer && s.onPeerData == nil {
		if receiverEpoch != s.localEpoch.Load() {
			logger.Debugf("jitsi: drop untargeted bridge frame senderEpoch=0x%08x localEpoch=0x%08x",
				senderEpoch, s.localEpoch.Load())
			return nil, false
		}
		if confirmed := s.peerEpoch.Load(); confirmed != 0 && senderEpoch != confirmed {
			logger.Debugf("jitsi: drop frame from unauthenticated peer senderEpoch=0x%08x peerEpoch=0x%08x",
				senderEpoch, confirmed)
			return nil, false
		}
		return frame.body, true
	}

	// a peer epoch change identifies fresh peer state, not a reason to
	// reconnect
	prev := s.peerEpoch.Load()
	if prev == 0 {
		s.peerEpoch.Store(senderEpoch)
	} else if prev != senderEpoch {
		if s.peerEpoch.CompareAndSwap(prev, senderEpoch) {
			s.resetRelayWindows()
		}
		if s.inReconnectGrace() {
			logger.Debugf("jitsi: peer epoch changed during grace period (0x%08x -> 0x%08x)",
				prev, senderEpoch)
		} else {
			logger.Debugf("jitsi: peer epoch changed (0x%08x -> 0x%08x), accepting fresh peer state",
				prev, senderEpoch)
		}
	}
	return frame.body, true
}

// returns the local bridge epoch carried in routing frames
func (s *Session) LocalPeerID() string {
	return fmt.Sprintf("%08x", s.localEpoch.Load())
}

// binds targeted single-peer traffic to an authenticated epoch
func (s *Session) ConfirmPeer(peerID string) error {
	value, err := strconv.ParseUint(peerID, 16, 32)
	if err != nil {
		return fmt.Errorf("parse peer id %q: %w", peerID, err)
	}
	epoch := uint32(value)
	if epoch == 0 {
		return fmt.Errorf("%w: epoch 0x%08x", engine.ErrInvalidPeerID, epoch)
	}
	if s.peerEpoch.Swap(epoch) != epoch {
		s.resetRelayWindows()
	}
	return nil
}

func (s *Session) inReconnectGrace() bool {
	last := s.lastReconnectAt.Load()
	if last == 0 {
		return false
	}
	return time.Since(time.Unix(0, last)) < reconnectGrace
}

// records the first valid sender and rebinds when that peer reconnects under a
// new JVB endpoint ID. Empty senders are broadcasts
func (s *Session) latchPeerEndpoint(from string) {
	if from == "" {
		return
	}
	s.peerEndpointSeen.Store(time.Now().UnixNano())
	cur := s.peerEndpoint.Load()
	if cur == nil {
		s.peerEndpoint.CompareAndSwap(nil, &from)
		return
	}
	if *cur == from {
		return
	}
	newFrom := from
	if s.peerEndpoint.CompareAndSwap(cur, &newFrom) {
		logger.Debugf("jitsi: peer latch re-bound %s -> %s (peer reconnected)", *cur, from)
	}
}

func (s *Session) resetPeerEpochs() {
	s.peerEpochMu.Lock()
	clear(s.peerEpochs)
	s.peerEpochMu.Unlock()
	s.resetRelayWindows()
}

func (s *Session) PeerSeen() bool {
	if s.peerEpoch.Load() != 0 {
		return true
	}
	jSess := s.jSess.Load()
	return jSess != nil && len(jSess.Endpoints()) > 0
}

// blocks until the encrypted handshake has confirmed a peer epoch
func (s *Session) WaitForPeer(ctx context.Context) error {
	const pollInterval = 50 * time.Millisecond
	for {
		if s.peerEpoch.Load() != 0 {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("wait for peer: %w", ctx.Err())
		case <-time.After(pollInterval):
		}
	}
}
