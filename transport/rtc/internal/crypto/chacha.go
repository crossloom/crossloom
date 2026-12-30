// package crypto implements the v2 encrypted record layer
package crypto

import (
	"container/list"
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"sync"
	"sync/atomic"

	"golang.org/x/crypto/chacha20poly1305"
	"golang.org/x/crypto/hkdf"
)

const (
	clientToServerLabel = "olcrtc/v2/client-to-server"
	serverToClientLabel = "olcrtc/v2/server-to-client"
	recordMagic         = "OLC2"
	noncePrefixSize     = chacha20poly1305.NonceSizeX - 8
	recordHeaderSize    = len(recordMagic) + 8 + noncePrefixSize
	replayWindowSize    = 64
	// replay states across every lane and sender prefix
	maxReplaySenders = 1024

	// magic, counter, sender prefix, and authentication tag
	WireOverhead = recordHeaderSize + chacha20poly1305.Overhead
)

var (
	ErrInvalidKeySize   = errors.New("invalid key size")
	ErrInvalidRole      = errors.New("invalid crypto role")
	ErrRecordTooShort   = errors.New("record too short")
	ErrBadRecordMagic   = errors.New("bad record magic")
	ErrInvalidCounter   = errors.New("invalid record counter")
	ErrAuthentication   = errors.New("record authentication failed")
	ErrReplayDuplicate  = errors.New("duplicate record")
	ErrReplayTooOld     = errors.New("record too old")
	ErrCounterExhausted = errors.New("record counter exhausted")
)

var noncePool = sync.Pool{
	New: func() any {
		return new([chacha20poly1305.NonceSizeX]byte)
	},
}

func acquireNonce() *[chacha20poly1305.NonceSizeX]byte {
	nonce, ok := noncePool.Get().(*[chacha20poly1305.NonceSizeX]byte)
	if ok {
		return nonce
	}
	return new([chacha20poly1305.NonceSizeX]byte)
}

type Role uint8

const (
	// sends with the client-to-server key and receives with the reverse key
	Client Role = iota + 1
	// sends with the server-to-client key and receives with the reverse key
	Server
)

func (r Role) String() string {
	switch r {
	case Client:
		return "client"
	case Server:
		return "server"
	default:
		return fmt.Sprintf("role(%d)", r)
	}
}

type sealState struct {
	aead    cipher.AEAD
	prefix  [noncePrefixSize]byte
	counter atomic.Uint64
}

type replayState struct {
	lane    string
	prefix  [noncePrefixSize]byte
	highest uint64
	seen    uint64
	element *list.Element
	// counts records jumped over when a higher counter arrived
	skipped uint64
	late    uint64
}

// the record reordering seen on one lane, summed over every sender in it
type ReorderStats struct {
	Skipped uint64
	Late    uint64
}

// holds one window per (lane, sender prefix), bounded by an LRU over all of
// them
type replayCache struct {
	mu    sync.Mutex
	lanes map[string]map[[noncePrefixSize]byte]*replayState
	lru   list.List
}

// owns one sender per lane and the shared receive replay state
type KeySet struct {
	sendAEAD cipher.AEAD
	lanesMu  sync.RWMutex
	lanes    map[string]*sealState // keyed by AAD; each numbers its own records
	receive  cipher.AEAD
	replay   replayCache
	// and role are what a session's keys are derived from (Session); a
	// session's own key set holds no psk
	psk  []byte
	role Role
}

// derives directional v2 keys from a 32-byte PSK and selects them by role
func NewKeySet(psk []byte, role Role) (*KeySet, error) {
	if len(psk) != chacha20poly1305.KeySize {
		return nil, fmt.Errorf("new key set: %w: got %d", ErrInvalidKeySize, len(psk))
	}
	clientKey, err := deriveKey(psk, clientToServerLabel)
	if err != nil {
		return nil, err
	}
	serverKey, err := deriveKey(psk, serverToClientLabel)
	if err != nil {
		return nil, err
	}
	keys, err := newKeySetForRole(clientKey, serverKey, role)
	if err != nil {
		return nil, err
	}
	keys.psk = append([]byte(nil), psk...)
	return keys, nil
}

func deriveKey(psk []byte, label string) ([chacha20poly1305.KeySize]byte, error) {
	var key [chacha20poly1305.KeySize]byte
	if _, err := io.ReadFull(hkdf.New(sha256.New, psk, nil, []byte(label)), key[:]); err != nil {
		return key, fmt.Errorf("derive %s key: %w", label, err)
	}
	return key, nil
}

func newKeySetForRole(clientKey, serverKey [chacha20poly1305.KeySize]byte, role Role) (*KeySet, error) {
	var sendKey, receiveKey []byte
	switch role {
	case Client:
		sendKey, receiveKey = clientKey[:], serverKey[:]
	case Server:
		sendKey, receiveKey = serverKey[:], clientKey[:]
	default:
		return nil, fmt.Errorf("new key set: %w: %d", ErrInvalidRole, role)
	}
	sendAEAD, err := chacha20poly1305.NewX(sendKey)
	if err != nil {
		return nil, fmt.Errorf("create send AEAD: %w", err)
	}
	receiveAEAD, err := chacha20poly1305.NewX(receiveKey)
	if err != nil {
		return nil, fmt.Errorf("create receive AEAD: %w", err)
	}
	return &KeySet{
		sendAEAD: sendAEAD,
		lanes:    make(map[string]*sealState, 3),
		receive:  receiveAEAD,
		role:     role,
		replay:   replayCache{lanes: make(map[string]map[[noncePrefixSize]byte]*replayState, 3)},
	}, nil
}

// returns the sender for aad, seeding a fresh random prefix the first time a
// lane is used
func (k *KeySet) laneState(aad []byte) (*sealState, error) {
	k.lanesMu.RLock()
	state := k.lanes[string(aad)]
	k.lanesMu.RUnlock()
	if state != nil {
		return state, nil
	}
	k.lanesMu.Lock()
	defer k.lanesMu.Unlock()
	if existing := k.lanes[string(aad)]; existing != nil {
		return existing, nil
	}
	state = &sealState{aead: k.sendAEAD}
	if _, err := rand.Read(state.prefix[:]); err != nil {
		return nil, fmt.Errorf("seed sender nonce prefix: %w", err)
	}
	k.lanes[string(aad)] = state
	return state, nil
}

// allocates and seals one v2 record with aad
func (k *KeySet) Seal(plaintext, aad []byte) ([]byte, error) {
	return k.SealInto(nil, plaintext, aad)
}

func (k *KeySet) SealInto(dst, plaintext, aad []byte) ([]byte, error) {
	state, err := k.laneState(aad)
	if err != nil {
		return nil, err
	}
	return sealWith(state, dst, plaintext, aad)
}

// appends one record numbered and prefixed by state to dst
func sealWith(state *sealState, dst, plaintext, aad []byte) ([]byte, error) {
	counter, err := state.nextCounter()
	if err != nil {
		return nil, err
	}
	base := len(dst)
	recordLen := recordHeaderSize + len(plaintext) + state.aead.Overhead()
	out := appendSpace(dst, recordLen)
	header := out[base : base+recordHeaderSize]
	copy(header, recordMagic)
	binary.BigEndian.PutUint64(header[len(recordMagic):], counter)
	copy(header[len(recordMagic)+8:], state.prefix[:])

	nonce := acquireNonce()
	copy(nonce[:noncePrefixSize], state.prefix[:])
	binary.BigEndian.PutUint64(nonce[noncePrefixSize:], counter)
	sealed := state.aead.Seal(out[:base+recordHeaderSize], nonce[:], plaintext, aad)
	noncePool.Put(nonce)
	return sealed, nil
}

func appendSpace(dst []byte, size int) []byte {
	if cap(dst)-len(dst) >= size {
		return dst[:len(dst)+size]
	}
	return append(dst, make([]byte, size)...)
}

func (s *sealState) nextCounter() (uint64, error) {
	for {
		current := s.counter.Load()
		if current == math.MaxUint64 {
			return 0, fmt.Errorf("seal record: %w", ErrCounterExhausted)
		}
		if s.counter.CompareAndSwap(current, current+1) {
			return current + 1, nil
		}
	}
}

// allocates and authenticates one v2 record with aad
func (k *KeySet) Open(record, aad []byte) ([]byte, error) {
	return k.OpenInto(nil, record, aad)
}

// appends authenticated plaintext to dst, then records the counter in the
// replay window of the record's lane and sender
func (k *KeySet) OpenInto(dst, record, aad []byte) ([]byte, error) {
	if len(record) < WireOverhead {
		return nil, fmt.Errorf("open record: %w: got %d", ErrRecordTooShort, len(record))
	}
	if string(record[:len(recordMagic)]) != recordMagic {
		return nil, fmt.Errorf("open record: %w", ErrBadRecordMagic)
	}
	counter := binary.BigEndian.Uint64(record[len(recordMagic):])
	if counter == 0 {
		return nil, fmt.Errorf("open record: %w", ErrInvalidCounter)
	}
	var prefix [noncePrefixSize]byte
	copy(prefix[:], record[len(recordMagic)+8:recordHeaderSize])
	nonce := acquireNonce()
	copy(nonce[:noncePrefixSize], prefix[:])
	binary.BigEndian.PutUint64(nonce[noncePrefixSize:], counter)

	plaintext, err := k.receive.Open(dst, nonce[:], record[recordHeaderSize:], aad)
	noncePool.Put(nonce)
	if err != nil {
		return nil, fmt.Errorf("open record: %w", ErrAuthentication)
	}
	if err := k.replay.accept(aad, prefix, counter); err != nil {
		return nil, fmt.Errorf("open record: %w", err)
	}
	return plaintext, nil
}

func (r *replayCache) accept(aad []byte, prefix [noncePrefixSize]byte, counter uint64) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	state := r.lanes[string(aad)][prefix]
	if state == nil {
		r.insert(aad, prefix, counter)
		return nil
	}
	if counter > state.highest {
		shift := counter - state.highest
		state.skipped += shift - 1
		if shift >= replayWindowSize {
			state.seen = 1
		} else {
			state.seen = state.seen<<shift | 1
		}
		state.highest = counter
		r.lru.MoveToFront(state.element)
		return nil
	}
	age := state.highest - counter
	if age >= replayWindowSize {
		return ErrReplayTooOld
	}
	mask := uint64(1) << age
	if state.seen&mask != 0 {
		return ErrReplayDuplicate
	}
	state.seen |= mask
	state.late++
	r.lru.MoveToFront(state.element)
	return nil
}

// reports the reordering seen on the lane aad names
func (k *KeySet) ReorderStats(aad []byte) ReorderStats {
	k.replay.mu.Lock()
	defer k.replay.mu.Unlock()
	var stats ReorderStats
	for _, state := range k.replay.lanes[string(aad)] {
		stats.Skipped += state.skipped
		stats.Late += state.late
	}
	return stats
}

func (r *replayCache) insert(aad []byte, prefix [noncePrefixSize]byte, counter uint64) {
	if r.lru.Len() >= maxReplaySenders {
		oldest := r.lru.Back()
		if state, ok := oldest.Value.(*replayState); ok {
			delete(r.lanes[state.lane], state.prefix)
		}
		r.lru.Remove(oldest)
	}
	lane := string(aad)
	senders := r.lanes[lane]
	if senders == nil {
		senders = make(map[[noncePrefixSize]byte]*replayState)
		r.lanes[lane] = senders
	}
	state := &replayState{lane: lane, prefix: prefix, highest: counter, seen: 1}
	state.element = r.lru.PushFront(state)
	senders[prefix] = state
}
