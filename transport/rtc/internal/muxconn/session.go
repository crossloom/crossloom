package muxconn

// the session keys of a pin group

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/crossloom/crossloom/transport/rtc/internal/crypto"
)

const (
	// bounds the key sets a group holds ready for hellos it has answered; the
	// client settles on one, the first it seals under
	maxOffered = 8
	// how long a session must have been silent under its own keys before a
	// stream open under the room key is read as its client back without them
	returnQuiet = 12 * time.Second
)

// the whole of the record a client sends under the keys it is leaving
var farewell = []byte{0}

var errRoomKeyRefused = fmt.Errorf("room key record after the switch: %w", crypto.ErrAuthentication)

// what an opened record turned out to be
type recordKind uint8

const (
	recordData   recordKind = iota // bytes for the stream or the datagram relay
	recordMarker                   // the peer has switched: nothing to deliver
	recordLeft                     // the peer has left this session
	recordBack                     // the peer is back without it: the record is the next session's
)

type agreement struct {
	session  atomic.Pointer[crypto.KeySet]
	offering atomic.Bool
	since    time.Time    // when the group switched; set before session is
	heard    atomic.Int64 // how long after since a record last opened under the session keys
	left     atomic.Bool  // the left handler has been told
	server   atomic.Bool  // there is a left handler
	mu       sync.Mutex
	offered  []*crypto.KeySet
	onLeft   func(control bool, frames []byte)
}

func (g *PinGroup) clock() time.Time {
	if g.now != nil {
		return g.now()
	}
	return time.Now()
}

// holds keys ready for a session whose welcome is about to be written, and
// reports whether it does
func (g *PinGroup) Offer(keys *crypto.KeySet) bool {
	a := &g.agreed
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.session.Load() != nil {
		return false
	}
	if len(a.offered) >= maxOffered {
		a.offered = append(a.offered[:0], a.offered[1:]...)
	}
	a.offered = append(a.offered, keys)
	a.offering.Store(true)
	return true
}

// switches the group to keys, the client's side of the switch: it seals under
// them from now on
func (g *PinGroup) Adopt(keys *crypto.KeySet) {
	g.agreed.mu.Lock()
	defer g.agreed.mu.Unlock()
	g.switchLocked(keys)
}

func (g *PinGroup) switchLocked(keys *crypto.KeySet) {
	a := &g.agreed
	if a.session.Load() == nil {
		a.since = g.clock()
	}
	// in this order: a record that finds nothing on offer finds the session
	// (open)
	a.session.Store(keys)
	a.offering.Store(false)
	a.offered = nil
}

// reports whether the group seals under session keys
func (g *PinGroup) Switched() bool { return g.agreed.session.Load() != nil }

// sets what is called, once, when the peer of a switched group has left its
// session
func (g *PinGroup) SetLeftHandler(handler func(control bool, frames []byte)) {
	g.agreed.mu.Lock()
	defer g.agreed.mu.Unlock()
	g.agreed.onLeft = handler
	g.agreed.server.Store(handler != nil)
}

// a group for a session started over under the same room key: the same pin, and
// nothing agreed yet
func (g *PinGroup) Fresh() *PinGroup {
	next := NewPinGroupFrom(g.src)
	if entry := g.Pinned(); entry != nil {
		next.pin(entry)
	}
	return next
}

func (g *PinGroup) peerLeft(control bool, frames []byte) {
	g.agreed.mu.Lock()
	handler := g.agreed.onLeft
	g.agreed.mu.Unlock()
	if handler != nil && g.agreed.left.CompareAndSwap(false, true) {
		handler(control, frames)
	}
}

// what the group seals under: the session's keys once it has switched, else the
// pinned room key's
func (g *PinGroup) sendKeys() *crypto.KeySet {
	if keys := g.agreed.session.Load(); keys != nil {
		return keys
	}
	if entry := g.Pinned(); entry != nil {
		return entry.Keys
	}
	return nil
}

// appends one record of the lane aad names to dst, under the keys the group
// sends with now
func (g *PinGroup) Seal(dst, plaintext, aad []byte) ([]byte, error) {
	keys := g.sendKeys()
	if keys == nil {
		return nil, crypto.ErrNoRingMatch
	}
	return keys.SealInto(dst, plaintext, aad)
}

// authenticates a record that is not part of a stream, a datagram, under the
// group's keys
func (g *PinGroup) Open(dst, record, aad []byte) ([]byte, error) {
	plaintext, kind, err := g.open(dst, record, aad)
	if err == nil && kind != recordData {
		return nil, errRoomKeyRefused
	}
	return plaintext, err
}

// conn's way in: under the session's keys once there is a session, before that
// under the ones on offer and the room key
func (g *PinGroup) open(dst, record, aad []byte) ([]byte, recordKind, error) {
	a := &g.agreed
	if a.offering.Load() {
		if plaintext, kind, matched, err := g.openOffered(dst, record, aad); matched {
			return plaintext, kind, err
		}
	}
	keys := a.session.Load()
	if keys == nil {
		plaintext, err := g.openRoom(dst, record, aad)
		return plaintext, recordData, err
	}
	opened, err := keys.OpenInto(dst, record, aad)
	switch {
	case err == nil:
		plaintext, kind := g.sessionRecord(opened)
		return plaintext, kind, nil
	case errors.Is(err, crypto.ErrAuthentication):
		return g.openReturn(dst, record, aad)
	default:
		return nil, recordData, err
	}
}

// tries the key sets held ready; the first a record opens under wins and the
// rest are dropped
func (g *PinGroup) openOffered(dst, record, aad []byte) ([]byte, recordKind, bool, error) {
	a := &g.agreed
	a.mu.Lock()
	defer a.mu.Unlock()
	for _, keys := range a.offered {
		plaintext, err := keys.OpenInto(dst, record, aad)
		if errors.Is(err, crypto.ErrAuthentication) {
			continue
		}
		if err != nil {
			return nil, recordData, true, err
		}
		g.switchLocked(keys)
		plaintext, kind := g.sessionRecord(plaintext)
		return plaintext, kind, true, nil
	}
	return nil, recordData, false, nil
}

// reads a record that opened under the session's keys
func (g *PinGroup) sessionRecord(plaintext []byte) ([]byte, recordKind) {
	g.agreed.heard.Store(int64(g.clock().Sub(g.agreed.since)))
	switch {
	case len(plaintext) == 0:
		return nil, recordMarker
	case len(plaintext) == len(farewell) && plaintext[0] == farewell[0]:
		return nil, recordLeft
	}
	return plaintext, recordData
}

// opens under the pinned room key, pairing the group first if it has none
func (g *PinGroup) openRoom(dst, record, aad []byte) ([]byte, error) {
	if entry := g.Pinned(); entry != nil {
		return entry.Keys.OpenInto(dst, record, aad)
	}
	// pairing is still open: the first record any ring entry opens becomes the
	// pin for the whole group (data and control)
	return g.pair(dst, record, aad)
}

// a record the session's keys did not open
func (g *PinGroup) openReturn(dst, record, aad []byte) ([]byte, recordKind, error) {
	a := &g.agreed
	silent := g.clock().Sub(a.since) - time.Duration(a.heard.Load())
	if !a.server.Load() || !isSmuxLane(aad) || silent < returnQuiet {
		return nil, recordData, errRoomKeyRefused
	}
	plaintext, err := g.openRoom(dst, record, aad)
	if err != nil {
		return nil, recordData, err
	}
	if _, opens := openedStreams(plaintext); !opens {
		return nil, recordData, errRoomKeyRefused
	}
	return plaintext, recordBack, nil
}

// reports whether aad names a lane that carries a smux session, data or
// control, rather than datagrams
func isSmuxLane(aad []byte) bool {
	return string(aad) == dataRecordAAD || string(aad) == controlRecordAAD
}
