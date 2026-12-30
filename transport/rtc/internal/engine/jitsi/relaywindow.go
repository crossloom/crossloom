package jitsi

import (
	"bytes"
	"encoding/binary"
	"time"

	"github.com/crossloom/crossloom/transport/rtc/internal/logger"
	"github.com/crossloom/crossloom/transport/rtc/internal/relaywin"
)

const (
	// the most that may be in flight to one destination, where the leg is fast
	// enough to carry it (relayHorizon)
	relayWindow = 192 << 10
	// keeps the sender's view within an eighth of the window of the truth, for
	// one ~100-byte message a mark
	relayMarkEvery = relayWindow / 8
	// sizes each destination's window for its leg (internal/relaywin)
	relayHorizon   = 3 * time.Second
	relayMinWindow = relaywin.DefaultMinWindow
	// a sender held this long since its last mark marks again, which is what
	// repairs a lost mark or echo
	relayProbeAfter = time.Second
	// a destination that has held the sender this long without echoing is gone
	// (liveness tears a session down in 15 s)
	relayDeadAfter = 30 * time.Second
	// how often a sender its window holds looks again, for probes and the dead
	// check
	relayRetry = relayProbeAfter / 4

	windowMark byte = 1
	windowEcho byte = 2
	// magic, kind, sender epoch, receiver epoch, counter
	windowFrameLen = 4 + 1 + 4 + 4 + 8
)

var bridgeWindowMagic = [4]byte{'O', 'L', 'W', '1'}

type windowFrame struct {
	kind          byte
	senderEpoch   uint32
	receiverEpoch uint32
	counter       uint64
}

func (f windowFrame) encode() []byte {
	b := make([]byte, windowFrameLen)
	copy(b, bridgeWindowMagic[:])
	b[4] = f.kind
	binary.BigEndian.PutUint32(b[5:9], f.senderEpoch)
	binary.BigEndian.PutUint32(b[9:13], f.receiverEpoch)
	binary.BigEndian.PutUint64(b[13:], f.counter)
	return b
}

func parseWindowFrame(payload []byte) (windowFrame, bool) {
	if len(payload) != windowFrameLen || !bytes.Equal(payload[:4], bridgeWindowMagic[:]) {
		return windowFrame{}, false
	}
	return windowFrame{
		kind:          payload[4],
		senderEpoch:   binary.BigEndian.Uint32(payload[5:9]),
		receiverEpoch: binary.BigEndian.Uint32(payload[9:13]),
		counter:       binary.BigEndian.Uint64(payload[13:]),
	}, true
}

// the window's pace in the engine; a test shortens it through
// Session.relayTiming and Session.relayWins
func defaultRelayTiming() relaywin.Timing {
	return relaywin.Timing{
		Window:     relayWindow,
		MarkEvery:  relayMarkEvery,
		ProbeAfter: relayProbeAfter,
		DeadAfter:  relayDeadAfter,
		Retry:      relayRetry,
		Horizon:    relayHorizon,
		MinWindow:  relayMinWindow,
	}
}

func sessionRelayTiming() relaywin.Timing {
	return defaultRelayTiming()
}

// names the window a frame to peerID counts against: that peer's in peer mode,
// the one peer's otherwise
func (s *Session) relayKey(peerID string) string {
	if s.onPeerData == nil {
		return ""
	}
	return peerID
}

// reports whether a frame to peerID may go now
func (s *Session) relayRoom(peerID string, now time.Time) (bool, uint64, bool) {
	ok, probe, counter := s.relayWins.Room(s.relayKey(peerID), now)
	return ok, counter, probe
}

// relayRoom that sends the probe it asks for
func (s *Session) relayReady(peerID string) bool {
	ok, counter, probe := s.relayRoom(peerID, time.Now())
	if probe {
		s.sendWindowFrame(peerID, windowMark, s.peerEpochFor(peerID), counter)
	}
	return ok
}

// holds the sender while the window toward peerID is full
func (s *Session) waitRelayRoom(peerID string, frame []byte) bool {
	key := s.relayKey(peerID)
	for {
		wake := s.relayWins.Wake(key)
		if s.relayReady(peerID) {
			return true
		}
		timer := time.NewTimer(s.relayWins.Timing().Retry)
		select {
		case <-s.done:
			timer.Stop()
			return false
		case <-wake:
		case <-timer.C:
		}
		timer.Stop()
		if !s.outboundFrameCurrent(frame) {
			return false
		}
	}
}

// counts a frame that went on the bridge toward peerID and marks the window
// when a mark is due
func (s *Session) relaySent(peerID string, n int) {
	if due, counter := s.relayWins.Sent(s.relayKey(peerID), n, time.Now()); due {
		s.sendWindowFrame(peerID, windowMark, s.peerEpochFor(peerID), counter)
	}
}

// puts a mark or an echo on the bridge without waiting
func (s *Session) sendWindowFrame(to string, kind byte, receiverEpoch uint32, counter uint64) {
	if receiverEpoch == 0 {
		return
	}
	frame := windowFrame{kind: kind, senderEpoch: s.localEpoch.Load(), receiverEpoch: receiverEpoch, counter: counter}
	var err error
	if s.sendHook != nil {
		err = s.sendHook(to, frame.encode())
	} else if jSess := s.jSess.Load(); jSess != nil {
		err = trySendEndpointRaw(jSess, to, frame.encode())
	}
	if err != nil && !s.closed.Load() {
		logger.Debugf("jitsi bridge window frame: %v", s.withhold(err))
	}
}

// takes a mark or an echo off the receive path and reports whether payload was
// one
func (s *Session) handleWindowFrame(from string, payload []byte) bool {
	f, ok := parseWindowFrame(payload)
	if !ok {
		return false
	}
	local := s.localEpoch.Load()
	if f.receiverEpoch != local || f.senderEpoch == 0 || f.senderEpoch == local {
		return true
	}
	switch f.kind {
	case windowMark:
		// every frame the peer sent before the mark has been handed up by now:
		// this loop delivers in order and onData returns first
		s.sendWindowFrame(from, windowEcho, f.senderEpoch, f.counter)
	case windowEcho:
		s.applyEcho(from, f)
	}
	return true
}

// moves the window toward from on and wakes a sender it held
func (s *Session) applyEcho(from string, f windowFrame) {
	if f.senderEpoch != s.echoerEpoch(from) {
		return
	}
	moved, turnedOn := s.relayWins.ApplyEchoAt(s.relayKey(from), f.counter, time.Now())
	if !moved {
		return
	}
	if turnedOn {
		logger.Debugf("jitsi bridge: %q echoes marks - relay window on", from)
	}
	s.wakePeerSender()
}

// the epoch an echo from endpoint from must carry: the one that peer's frames
// come under in peer mode
func (s *Session) echoerEpoch(from string) uint32 {
	if s.onPeerData == nil {
		if ep := s.peerEndpoint.Load(); ep == nil || *ep != from {
			return 0
		}
		return s.peerEpoch.Load()
	}
	s.peerEpochMu.Lock()
	defer s.peerEpochMu.Unlock()
	return s.peerEpochs[from]
}

// forgets every window: this session or its peer starts over
func (s *Session) resetRelayWindows() {
	s.relayWins.ResetAll()
	s.wakePeerSender()
}
