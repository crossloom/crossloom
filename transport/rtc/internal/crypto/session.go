package crypto

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"io"

	"golang.org/x/crypto/chacha20poly1305"
	"golang.org/x/crypto/hkdf"
)

// the labels of a session's two directional keys
const (
	sessionClientToServerLabel = "olcrtc v3 session client-to-server"
	sessionServerToClientLabel = "olcrtc v3 session server-to-client"
)

var ErrNotARoomKeySet = errors.New("session keys derive from a room key set only")

// derives the keys of one session from the secret the two ends of its handshake
// agreed on and the room key of k, for the same role. ikm is shared followed by
// the room key, salt is the digest of the handshake's transcript
func (k *KeySet) Session(shared, salt []byte) (*KeySet, error) {
	if k.psk == nil {
		return nil, ErrNotARoomKeySet
	}
	ikm := make([]byte, 0, len(shared)+len(k.psk))
	ikm = append(append(ikm, shared...), k.psk...)
	defer clear(ikm)
	var clientKey, serverKey [chacha20poly1305.KeySize]byte
	defer clear(clientKey[:])
	defer clear(serverKey[:])
	for _, derive := range []struct {
		label string
		key   []byte
	}{{sessionClientToServerLabel, clientKey[:]}, {sessionServerToClientLabel, serverKey[:]}} {
		if _, err := io.ReadFull(hkdf.New(sha256.New, ikm, salt, []byte(derive.label)), derive.key); err != nil {
			return nil, fmt.Errorf("derive %s key: %w", derive.label, err)
		}
	}
	return newKeySetForRole(clientKey, serverKey, k.role)
}

// makes every lane draw a new sender prefix and count from one again
func (k *KeySet) Renew() {
	k.lanesMu.Lock()
	defer k.lanesMu.Unlock()
	clear(k.lanes)
}
