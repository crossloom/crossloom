// package common provides the building blocks shared by the video-track based
// transports
package common

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"hash/crc32"
	"sync"
	"time"
)

// returns 8 random hex characters for use as a per-peer suffix on track and
// stream IDs
func RandomID() string {
	var b [4]byte
	if _, err := rand.Read(b[:]); err != nil {
		return fmt.Sprintf("%08x", time.Now().UnixNano())
	}
	return hex.EncodeToString(b[:])
}

// splits data into chunks of at most maxSize bytes
func FragmentPayload(data []byte, maxSize int) [][]byte {
	if len(data) == 0 {
		return [][]byte{{}}
	}
	if maxSize <= 0 {
		return [][]byte{data}
	}
	out := make([][]byte, 0, (len(data)+maxSize-1)/maxSize)
	for start := 0; start < len(data); start += maxSize {
		end := start + maxSize
		if end > len(data) {
			end = len(data)
		}
		out = append(out, data[start:end])
	}
	return out
}

// reassembly limits
const (
	// the largest reassembled message accepted from the wire
	MaxMessageLen = 256 * 1024
	// the largest fragment count accepted from the wire
	MaxFragments = 4096
)

// describes one piece of a fragmented message on the wire
type Fragment struct {
	Seq       uint32
	CRC       uint32
	TotalLen  uint32
	FragIdx   uint16
	FragTotal uint16
	// the crc32 of Payload, verified before the fragment is stored
	FragCRC uint32
	Payload []byte
}

// returns f with FragCRC derived from its payload
func (f Fragment) WithPayloadCRC() Fragment {
	f.FragCRC = crc32.ChecksumIEEE(f.Payload)
	return f
}

// reports whether the fragment's self-describing fields are consistent and
// within the reassembly limits
func (f Fragment) valid() bool {
	if f.FragTotal == 0 || f.FragTotal > MaxFragments || f.FragIdx >= f.FragTotal {
		return false
	}
	if f.TotalLen > MaxMessageLen {
		return false
	}
	// a message of L bytes never splits into more than max(L, 1) fragments
	if uint32(f.FragTotal) > max(f.TotalLen, 1) {
		return false
	}
	if uint64(len(f.Payload)) > uint64(f.TotalLen) {
		return false
	}
	return crc32.ChecksumIEEE(f.Payload) == f.FragCRC
}

type InboundMessage struct {
	TotalLen uint32
	CRC      uint32
	frags    [][]byte
	remain   int
	// the monotonic insertion counter used to evict the oldest incomplete
	// message when the pending set exceeds its cap
	added uint64
}

// holds inbound message state and a sliding window of recently delivered (seq,
// crc) pairs so duplicate fragments resolve to a fresh ack rather than a
// re-delivery
type Reassembler struct {
	mu      sync.Mutex
	inbound map[uint32]*InboundMessage
	// the live half of the dedup window and previous the half it replaced
	delivered map[uint32]uint32
	previous  map[uint32]uint32
	maxRecent int
	// bounds the number of incomplete messages held at once
	maxPending int
	addCounter uint64
}

// creates a reassembler with the given recent-delivery cap
func NewReassembler(maxRecent int) *Reassembler {
	if maxRecent <= 0 {
		maxRecent = 256
	}
	return &Reassembler{
		inbound:    make(map[uint32]*InboundMessage),
		delivered:  make(map[uint32]uint32),
		previous:   make(map[uint32]uint32),
		maxRecent:  maxRecent,
		maxPending: maxRecent,
	}
}

func (r *Reassembler) Reset() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.inbound = make(map[uint32]*InboundMessage)
	r.delivered = make(map[uint32]uint32, r.maxRecent)
	r.previous = make(map[uint32]uint32)
	r.addCounter = 0
}

type Result int

const (
	// means the fragment was malformed or out of range
	ResultIgnore Result = iota
	// means the fragment was stored but the message is not fully reassembled
	// yet
	ResultPartial
	// means the message identified by (Seq, CRC) was already delivered
	ResultDuplicate
	// means the message is complete; Data carries the reassembled payload
	ResultDelivered
)

// integrates fragment into reassembly state and returns one of the Result
// values
func (r *Reassembler) Push(fragment Fragment) (Result, []byte) {
	if !fragment.valid() {
		return ResultIgnore, nil
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	if r.alreadyDelivered(fragment) {
		return ResultDuplicate, nil
	}

	msg := r.upsert(fragment)
	r.storeChunk(msg, fragment)
	if msg.remain > 0 {
		return ResultPartial, nil
	}
	return r.deliver(fragment.Seq, msg)
}

func (r *Reassembler) alreadyDelivered(fragment Fragment) bool {
	if crc, ok := r.delivered[fragment.Seq]; ok {
		return crc == fragment.CRC
	}
	crc, ok := r.previous[fragment.Seq]
	return ok && crc == fragment.CRC
}

// returns the inbound message tracking entry for fragment.Seq, creating a fresh
// entry if no compatible one is present
func (r *Reassembler) upsert(fragment Fragment) *InboundMessage {
	msg, ok := r.inbound[fragment.Seq]
	if ok && msg.CRC == fragment.CRC && msg.TotalLen == fragment.TotalLen &&
		len(msg.frags) == int(fragment.FragTotal) {
		return msg
	}
	r.addCounter++
	msg = &InboundMessage{
		TotalLen: fragment.TotalLen,
		CRC:      fragment.CRC,
		frags:    make([][]byte, fragment.FragTotal),
		remain:   int(fragment.FragTotal),
		added:    r.addCounter,
	}
	r.inbound[fragment.Seq] = msg
	r.evictOldestIfFull(fragment.Seq)
	return msg
}

// drops the oldest incomplete message when the pending set exceeds its cap,
// preventing unbounded memory growth from messages whose fragments are never
// fully received. keep is never evicted
func (r *Reassembler) evictOldestIfFull(keep uint32) {
	if r.maxPending <= 0 || len(r.inbound) <= r.maxPending {
		return
	}
	var (
		oldestSeq   uint32
		oldestAdded uint64
		found       bool
	)
	for seq, m := range r.inbound {
		if seq == keep {
			continue
		}
		if !found || m.added < oldestAdded {
			oldestSeq, oldestAdded, found = seq, m.added, true
		}
	}
	if found {
		delete(r.inbound, oldestSeq)
	}
}

func (r *Reassembler) storeChunk(msg *InboundMessage, fragment Fragment) {
	if msg.frags[fragment.FragIdx] != nil {
		return
	}
	chunk := make([]byte, len(fragment.Payload))
	copy(chunk, fragment.Payload)
	msg.frags[fragment.FragIdx] = chunk
	msg.remain--
}

func (r *Reassembler) deliver(seq uint32, msg *InboundMessage) (Result, []byte) {
	delete(r.inbound, seq)
	data := assemble(msg)
	if crc32.ChecksumIEEE(data) != msg.CRC {
		return ResultIgnore, nil
	}
	if len(r.delivered) >= r.maxRecent {
		r.previous = r.delivered
		r.delivered = make(map[uint32]uint32, r.maxRecent)
	}
	r.delivered[seq] = msg.CRC
	return ResultDelivered, data
}

func assemble(msg *InboundMessage) []byte {
	size := 0
	for _, frag := range msg.frags {
		size += len(frag)
	}
	if uint64(size) > uint64(msg.TotalLen) {
		size = int(msg.TotalLen)
	}
	out := make([]byte, 0, size)
	for _, frag := range msg.frags {
		if len(out)+len(frag) > size {
			return append(out, frag[:size-len(out)]...)
		}
		out = append(out, frag...)
	}
	return out
}
