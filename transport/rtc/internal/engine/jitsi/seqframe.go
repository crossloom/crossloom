package jitsi

import (
	"bytes"
	"encoding/binary"
	"errors"
	"time"

	"github.com/crossloom/crossloom/transport/rtc/internal/logger"
)

const (
	// the header of a sequenced frame
	seqHeaderLen = 17
	// the header of an OLR1 frame: magic and two epochs
	plainHeaderLen = 12

	seqKindData  byte = 0
	seqKindReset byte = 1

	// the heart of the line a session logs when a frame went missing on the
	// relay, which the gate reads
	FrameGapLog = "a frame went missing on the relay"

	clientGapLine = "jitsi bridge: " + FrameGapLog + " - starting over"
	serverGapLine = "jitsi bridge: " + FrameGapLog + " from a peer - it is told to start over"
)

var bridgeSeqMagic = [4]byte{'O', 'L', 'R', '2'}

var errSeqFrameKind = errors.New("jitsi: sequenced frame of an unknown kind, or a reset with a body")

type seqFrame struct {
	kind          byte
	senderEpoch   uint32
	receiverEpoch uint32
	seq           uint32
	body          []byte
}

// lays f out; a body past the bridge's message size is ErrSendTooLarge
func encodeSeqFrame(f seqFrame) ([]byte, error) {
	if len(f.body)+seqHeaderLen > bridgeMaxMessageSize {
		return nil, ErrSendTooLarge
	}
	if f.kind > seqKindReset || (f.kind == seqKindReset && len(f.body) != 0) {
		return nil, errSeqFrameKind
	}
	b := make([]byte, seqHeaderLen+len(f.body))
	copy(b, bridgeSeqMagic[:])
	binary.BigEndian.PutUint32(b[4:8], f.senderEpoch)
	binary.BigEndian.PutUint32(b[8:12], f.receiverEpoch)
	b[12] = f.kind
	binary.BigEndian.PutUint32(b[13:17], f.seq)
	copy(b[seqHeaderLen:], f.body)
	return b, nil
}

// reads a sequenced frame: false for fewer than 17 bytes, another magic, a kind
// other than 0 or 1, or a reset with a body
func parseSeqFrame(b []byte) (seqFrame, bool) {
	if len(b) < seqHeaderLen || !bytes.Equal(b[:4], bridgeSeqMagic[:]) {
		return seqFrame{}, false
	}
	f := seqFrame{
		kind:          b[12],
		senderEpoch:   binary.BigEndian.Uint32(b[4:8]),
		receiverEpoch: binary.BigEndian.Uint32(b[8:12]),
		seq:           binary.BigEndian.Uint32(b[13:17]),
		body:          b[seqHeaderLen:],
	}
	if f.kind > seqKindReset || (f.kind == seqKindReset && len(f.body) != 0) {
		return seqFrame{}, false
	}
	return f, true
}

// the number after prev: 1, 2, ... 0xFFFFFFFF, then 1 again. 0 is never a
// number of a frame
func nextSeq(prev uint32) uint32 {
	if prev == 0xFFFFFFFF {
		return 1
	}
	return prev + 1
}

// the numbering toward one destination: the last number used under one (sender,
// receiver) epoch pair
type seqLane struct {
	sender, receiver, last uint32
}

// what a receiver knows of one sending endpoint: the epoch pair its frames came
// under and the last number it accepted
type seqStream struct {
	sender, receiver, last uint32
	broken                 bool
	seen                   uint64
	// when a server last repeated its reset to this endpoint
	resetAt time.Time
}

// the least time between two repeats of a reset to one endpoint
const resetRepeatEvery = time.Second

// the magic of the data frames this session speaks
func (s *Session) dataMagic() [4]byte {
	if s.sequenced {
		return bridgeSeqMagic
	}
	return bridgeMagic
}

// the header of the data frames this session speaks
func (s *Session) frameHeaderLen() int {
	if s.sequenced {
		return seqHeaderLen
	}
	return plainHeaderLen
}

// numbers a data frame as it goes on the bridge, in place
func (s *Session) stampSeq(to string, frame []byte) {
	if !s.sequenced || len(frame) <= seqHeaderLen || !bytes.Equal(frame[:4], bridgeSeqMagic[:]) ||
		frame[12] != seqKindData {
		return
	}
	sender := binary.BigEndian.Uint32(frame[4:8])
	receiver := binary.BigEndian.Uint32(frame[8:12])
	if receiver == 0 && s.onPeerData != nil {
		return
	}
	key := s.relayKey(to)
	s.seqMu.Lock()
	lane := s.seqOut[key]
	if lane == nil {
		lane = &seqLane{}
		s.seqOut[key] = lane
	}
	if lane.sender != sender || lane.receiver != receiver {
		*lane = seqLane{sender: sender, receiver: receiver}
	}
	lane.last = nextSeq(lane.last)
	binary.BigEndian.PutUint32(frame[13:17], lane.last)
	s.seqMu.Unlock()
}

// reads the sequencing of a payload that carries the session's data magic
func (s *Session) readSeqFrame(from string, payload []byte) (seqFrame, bool) {
	if !s.sequenced {
		return seqFrame{}, true
	}
	sf, ok := parseSeqFrame(payload)
	if !ok {
		return seqFrame{}, false
	}
	if sf.kind == seqKindReset {
		s.handleResetFrame(from, sf)
		return seqFrame{}, false
	}
	return sf, true
}

// says whether a numbered frame is the next of the stream st (nil for none),
// and whether it starts a new stream
func seqAcceptable(st *seqStream, f seqFrame) (bool, bool) {
	fresh := st == nil || st.sender != f.senderEpoch || st.receiver != f.receiverEpoch
	if fresh {
		// the receiver was there for every frame addressed to it, so such a
		// stream starts at 1
		return true, f.receiverEpoch == 0 || f.seq == 1
	}
	return false, f.seq == nextSeq(st.last)
}

// decides whether a frame the epoch rules accepted is delivered, and answers a
// gap
func (s *Session) admitSeq(from string, f seqFrame) bool {
	if f.seq == 0 {
		return true
	}
	s.seqMu.Lock()
	st := s.seqIn[from]
	if st != nil && st.broken && st.sender == f.senderEpoch {
		// a frame on a broken stream: a server says again that the endpoint
		// must start over, since the first reset may have been lost, or may
		// have reached a client that did not yet know our epoch
		repeat := s.onPeerData != nil && from != "" && s.resetDueLocked(st)
		last := st.last
		s.seqMu.Unlock()
		if repeat {
			s.sendResetFrame(from, f.senderEpoch, last)
		}
		return false
	}
	fresh, ok := seqAcceptable(st, f)
	if st == nil {
		s.forgetOldestStreamLocked()
		st = &seqStream{}
		s.seqIn[from] = st
	}
	if fresh {
		*st = seqStream{sender: f.senderEpoch, receiver: f.receiverEpoch}
	}
	s.seqTick++
	st.seen = s.seqTick
	if ok {
		st.last = f.seq
	} else {
		st.broken = true
	}
	last := st.last
	s.seqMu.Unlock()
	if !ok {
		s.answerGap(from, f.senderEpoch, last)
	}
	return ok
}

// reports whether a reset may be repeated to the endpoint of st now, and counts
// it if so
func (s *Session) resetDueLocked(st *seqStream) bool {
	now := time.Now()
	if s.seqNow != nil {
		now = s.seqNow()
	}
	if !st.resetAt.IsZero() && now.Before(st.resetAt.Add(resetRepeatEvery)) {
		return false
	}
	st.resetAt = now
	return true
}

// keeps the stream table at maxPeerEpochs: the stream unseen longest goes first
func (s *Session) forgetOldestStreamLocked() {
	if len(s.seqIn) < maxPeerEpochs {
		return
	}
	oldest, found := "", false
	var oldestSeen uint64
	for id, st := range s.seqIn {
		if !found || st.seen < oldestSeen {
			oldest, oldestSeen, found = id, st.seen, true
		}
	}
	if found {
		delete(s.seqIn, oldest)
	}
}

func (s *Session) answerGap(from string, senderEpoch, last uint32) {
	if s.onPeerData == nil {
		logger.Warnf(clientGapLine)
		s.requestReconnect("sequence gap")
		return
	}
	logger.Warnf(serverGapLine)
	if from != "" {
		s.sendResetFrame(from, senderEpoch, last)
	}
}

// tells endpoint to that frames of its sender epoch receiverEpoch were lost
// after number last
func (s *Session) sendResetFrame(to string, receiverEpoch, last uint32) {
	frame, err := encodeSeqFrame(seqFrame{
		kind: seqKindReset, senderEpoch: s.localEpoch.Load(), receiverEpoch: receiverEpoch, seq: last,
	})
	if err != nil {
		return
	}
	if s.sendHook != nil {
		err = s.sendHook(to, frame)
	} else if jSess := s.jSess.Load(); jSess != nil {
		err = trySendEndpointRaw(jSess, to, frame)
	}
	if err != nil && !s.closed.Load() {
		logger.Debugf("jitsi bridge reset frame: %v", s.withhold(err))
	}
}

// acts on a reset: only a single-peer session does, only from its confirmed
// peer (and the endpoint latched for it)
func (s *Session) handleResetFrame(from string, f seqFrame) {
	if s.onPeerData != nil {
		return
	}
	peer := s.peerEpoch.Load()
	if peer == 0 || f.senderEpoch != peer || f.receiverEpoch != s.localEpoch.Load() {
		return
	}
	if ep := s.peerEndpoint.Load(); ep != nil && *ep != from {
		return
	}
	s.requestReconnect("the peer reported a sequence gap")
}

// takes a new local epoch, and with it forgets every lane and stream
func (s *Session) startLocalEpoch(epoch uint32) {
	s.localEpoch.Store(epoch)
	s.resetSeq()
}

// forgets every lane and stream: the local epoch changed, and the numbers of
// the old one mean nothing to the frames after
func (s *Session) resetSeq() {
	s.seqMu.Lock()
	clear(s.seqOut)
	clear(s.seqIn)
	s.seqMu.Unlock()
}

// forgets the numbering toward a peer whose queue was reaped
func (s *Session) dropSeqLane(peerID string) {
	s.seqMu.Lock()
	delete(s.seqOut, peerID)
	s.seqMu.Unlock()
}
