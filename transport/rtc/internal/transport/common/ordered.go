package common

import (
	"errors"
	"hash/crc32"
	"sync"
)

var ErrWindowClosed = errors.New("window closed")

// how many messages past the next one an ordered receiver holds
const DefaultOrderedAhead = 128

// bounds what a receiver holds for a peer that is not sending the message it is
// waiting for
const DefaultOrderedBytes = 1 << 20

// how many stream ids an ordered receiver remembers having left, so the late
// frames of one cannot pull it back
const retiredStreams = 4

// reassembles an ordered stream and hands messages up in the sender's order
type Ordered struct {
	mu       sync.Mutex
	stream   uint32
	next     uint32
	started  bool
	partial  map[uint32]*InboundMessage
	held     map[uint32][]byte
	retired  [retiredStreams]uint32
	retireAt int
	ahead    uint32
	maxBytes int
	bytes    int
}

// creates a receiver that holds at most ahead messages, and maxBytes of them,
// past the next one; zero takes the defaults
func NewOrdered(ahead, maxBytes int) *Ordered {
	if ahead <= 0 {
		ahead = DefaultOrderedAhead
	}
	if maxBytes <= 0 {
		maxBytes = DefaultOrderedBytes
	}
	return &Ordered{
		partial:  make(map[uint32]*InboundMessage),
		held:     make(map[uint32][]byte),
		ahead:    uint32(ahead),
		maxBytes: maxBytes,
	}
}

func (o *Ordered) Push(frame Frame) (bool, [][]byte) {
	fragment := Fragment{
		Seq: frame.Seq, CRC: frame.CRC, TotalLen: frame.TotalLen,
		FragIdx: frame.FragIdx, FragTotal: frame.FragTotal,
		FragCRC: frame.FragCRC, Payload: frame.Payload,
	}
	if !fragment.valid() {
		return false, nil
	}

	o.mu.Lock()
	defer o.mu.Unlock()

	if !o.adopt(frame) {
		return false, nil
	}
	if before(frame.Seq, o.next) {
		return true, nil // already delivered; the peer lost our acknowledgement
	}
	if !before(frame.Seq, o.next+o.ahead) {
		return false, nil // further ahead than any window of ours reaches
	}
	if frame.Seq != o.next && o.bytes+len(frame.Payload) > o.maxBytes {
		// full of messages waiting on one that has not arrived
		return false, nil
	}
	ready := o.skipTo(frame.Floor)
	return true, append(ready, o.store(fragment)...)
}

// binds the receiver to the frame's stream, taking its floor as the next
// message to deliver
func (o *Ordered) adopt(frame Frame) bool {
	if o.started && o.stream == frame.Stream {
		return true
	}
	if o.hasRetired(frame.Stream) {
		return false
	}
	if o.started {
		o.retired[o.retireAt] = o.stream
		o.retireAt = (o.retireAt + 1) % retiredStreams
	}
	clear(o.partial)
	clear(o.held)
	o.bytes = 0
	o.stream, o.next, o.started = frame.Stream, frame.Floor, true
	return true
}

func (o *Ordered) hasRetired(stream uint32) bool {
	for _, id := range o.retired {
		if id != 0 && id == stream {
			return true
		}
	}
	return false
}

// moves past the messages the sender reports acknowledged, which this receiver
// may still be holding
func (o *Ordered) skipTo(floor uint32) [][]byte {
	if !before(o.next, floor) {
		return nil
	}
	var ready [][]byte
	for ; before(o.next, floor); o.next++ {
		if data, ok := o.held[o.next]; ok {
			ready = append(ready, data)
			o.bytes -= len(data)
			delete(o.held, o.next)
		}
		o.drop(o.next)
	}
	return append(ready, o.drain()...)
}

// adds one fragment and returns whatever became deliverable
func (o *Ordered) store(fragment Fragment) [][]byte {
	msg, ok := o.partial[fragment.Seq]
	if !ok || msg.CRC != fragment.CRC || msg.TotalLen != fragment.TotalLen ||
		len(msg.frags) != int(fragment.FragTotal) {
		// a message that replaces another at this seq gives back the bytes the
		// old one held, or they stay counted for good
		o.drop(fragment.Seq)
		msg = &InboundMessage{
			TotalLen: fragment.TotalLen,
			CRC:      fragment.CRC,
			frags:    make([][]byte, fragment.FragTotal),
			remain:   int(fragment.FragTotal),
		}
		o.partial[fragment.Seq] = msg
	}
	if msg.frags[fragment.FragIdx] == nil {
		chunk := make([]byte, len(fragment.Payload))
		copy(chunk, fragment.Payload)
		msg.frags[fragment.FragIdx] = chunk
		msg.remain--
		o.bytes += len(chunk)
	}
	if msg.remain > 0 {
		return nil
	}
	o.drop(fragment.Seq)
	data := assemble(msg)
	if crc32.ChecksumIEEE(data) != msg.CRC {
		return nil
	}
	if fragment.Seq != o.next {
		if old, held := o.held[fragment.Seq]; held {
			o.bytes -= len(old) // the new message replaces the held one
		}
		o.held[fragment.Seq] = data
		o.bytes += len(data)
		return nil
	}
	o.next++
	return append([][]byte{data}, o.drain()...)
}

// takes the messages held behind the one just delivered
func (o *Ordered) drain() [][]byte {
	var ready [][]byte
	for {
		data, ok := o.held[o.next]
		if !ok {
			return ready
		}
		delete(o.held, o.next)
		o.bytes -= len(data)
		o.next++
		ready = append(ready, data)
	}
}

// forgets the half-assembled message at seq and the bytes it held
func (o *Ordered) drop(seq uint32) {
	msg, ok := o.partial[seq]
	if !ok {
		return
	}
	for _, chunk := range msg.frags {
		o.bytes -= len(chunk)
	}
	delete(o.partial, seq)
}

func (o *Ordered) Reset() {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.started, o.stream, o.next, o.bytes = false, 0, 0, 0
	o.retired, o.retireAt = [retiredStreams]uint32{}, 0
	clear(o.partial)
	clear(o.held)
}

// reports whether sequence number a comes before b, wrapping like a serial
// number
func before(a, b uint32) bool {
	return int32(a-b) < 0
}
