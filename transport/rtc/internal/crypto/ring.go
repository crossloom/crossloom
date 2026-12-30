package crypto

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
)

// the length of the hex key identifier exposed in stats
const KeyIDLen = 16

var (
	ErrNoRingMatch = errors.New("no ring key opens this record")
	ErrEmptyRing   = errors.New("ring requires at least one key")
)

// pairs one key set with the stable identifier used for metering
type RingEntry struct {
	Keys  *KeySet
	KeyID string
	Key   string // as given
}

// an ordered, immutable set of candidate keys a server may serve peers under
type KeyRing struct {
	entries []RingEntry
}

func keyID(raw []byte) string {
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])[:KeyIDLen]
}

// builds a ring for role from 64-hex keys, keeping order and dropping exact
// duplicates
func NewKeyRing(keysHex []string, role Role) (*KeyRing, error) {
	return buildRing(nil, keysHex, role)
}

// builds the ring for keysHex as NewKeyRing does, except that a key r already
// holds keeps r's entry
func (r *KeyRing) Reload(keysHex []string, role Role) (*KeyRing, error) {
	return buildRing(r, keysHex, role)
}

// NewKeyRing over an optional ring whose entries it reuses
func buildRing(prev *KeyRing, keysHex []string, role Role) (*KeyRing, error) {
	if len(keysHex) == 0 {
		return nil, ErrEmptyRing
	}
	seen := make(map[string]struct{}, len(keysHex))
	entries := make([]RingEntry, 0, len(keysHex))
	for i, keyHex := range keysHex {
		raw, err := hex.DecodeString(keyHex)
		if err != nil {
			return nil, fmt.Errorf("ring key %d: decode hex: %w", i, err)
		}
		if _, dup := seen[string(raw)]; dup {
			continue
		}
		id := keyID(raw)
		if kept := prev.find(id); kept != nil {
			seen[string(raw)] = struct{}{}
			entries = append(entries, RingEntry{Keys: kept.Keys, KeyID: id, Key: keyHex})
			continue
		}
		keys, err := NewKeySet(raw, role)
		if err != nil {
			return nil, fmt.Errorf("ring key %d: %w", i, err)
		}
		seen[string(raw)] = struct{}{}
		entries = append(entries, RingEntry{Keys: keys, KeyID: id, Key: keyHex})
	}
	return &KeyRing{entries: entries}, nil
}

// wraps an already-built key set as a one-entry ring
func SingleEntry(keys *KeySet, keyID string) *KeyRing {
	return &KeyRing{entries: []RingEntry{{Keys: keys, KeyID: keyID}}}
}

func (r *KeyRing) Len() int { return len(r.entries) }

// reports whether the ring serves keys: some entry of it is that very key set
func (r *KeyRing) Holds(keys *KeySet) bool {
	if r == nil || keys == nil {
		return false
	}
	for i := range r.entries {
		if r.entries[i].Keys == keys {
			return true
		}
	}
	return false
}

// returns the entry with this id, or nil
func (r *KeyRing) find(keyID string) *RingEntry {
	if r == nil || keyID == "" {
		return nil
	}
	for i := range r.entries {
		if r.entries[i].KeyID == keyID {
			return &r.entries[i]
		}
	}
	return nil
}

func (r *KeyRing) Entries() []RingEntry { return r.entries }

// tries each entry in order and returns the plaintext (appended to dst) with
// the entry that opened the record
func (r *KeyRing) TryOpen(dst, record, aad []byte) ([]byte, *RingEntry, error) {
	for i := range r.entries {
		pt, err := r.entries[i].Keys.OpenInto(dst, record, aad)
		if err == nil {
			return pt, &r.entries[i], nil
		}
		if !errors.Is(err, ErrAuthentication) {
			return nil, nil, err
		}
	}
	return nil, nil, ErrNoRingMatch
}
