package handshake

// a session's own keys, and a server that proves itself

import (
	"crypto/ecdh"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
)

const (
	// opens the bytes the server's identity signs, and whose digest salts the
	// session's keys
	transcriptPrefix = "olcrtc v3 welcome\n"
	shareSize        = 32
)

var (
	ErrServerUnproven = errors.New("the server did not prove itself")
	ErrKeyShare       = errors.New("invalid key share")
)

type Share struct {
	Shared []byte
	Salt   []byte
}

// clears the secret once the keys are derived
func (s *Share) Wipe() { clear(s.Shared) }

// what a client says in its hello and asks of the welcome
type Offer struct {
	DeviceID string
	Claims   map[string]any
	// the server's public identity, when the client knows it
	ServerKey ed25519.PublicKey

	challenge string
	private   *ecdh.PrivateKey // the hello's own, dropped with the offer
	hello     []byte           // the message as it was sent
}

type Answer struct {
	SessionID string
	PeerID    string
	// nil when the server offered no key share: the session stays under the
	// room key
	Share *Share
}

type Terms struct {
	PeerID string
	// signs the transcript; nil for a server without one
	Identity ed25519.PrivateKey
	// takes the session's share before the welcome is written, and reports
	// whether the server holds its keys ready
	Agree func(*Share) bool
}

func newShare() (*ecdh.PrivateKey, error) {
	key, err := ecdh.X25519().GenerateKey(rand.Reader)
	if err != nil {
		return nil, fmt.Errorf("generate key share: %w", err)
	}
	return key, nil
}

// reads a peer's public key and agrees on the secret with it. ecdh refuses an
// all-zero secret
func parseShare(private *ecdh.PrivateKey, peerHex string) ([]byte, []byte, error) {
	peer, err := hex.DecodeString(peerHex)
	if err != nil || len(peer) != shareSize {
		return nil, nil, ErrKeyShare
	}
	public, err := ecdh.X25519().NewPublicKey(peer)
	if err != nil {
		return nil, nil, ErrKeyShare
	}
	shared, err := private.ECDH(public)
	if err != nil {
		return nil, nil, ErrKeyShare
	}
	return shared, peer, nil
}

// the prefix, then each part as its length, four bytes big endian, and its
// bytes
func transcript(hello, serverShare []byte, sessionID, peerID string) []byte {
	out := []byte(transcriptPrefix)
	for _, part := range [][]byte{hello, serverShare, []byte(sessionID), []byte(peerID)} {
		out = binary.BigEndian.AppendUint32(out, uint32(len(part)))
		out = append(out, part...)
	}
	return out
}

// checks the welcome's key share and, for a pinned server, its proof
func (o *Offer) share(w *Welcome) (*Share, error) {
	if o.private == nil {
		return nil, nil
	}
	unproven := func(err error) error {
		if o.ServerKey == nil {
			return err
		}
		return fmt.Errorf("%w: %w", ErrServerUnproven, err)
	}
	if w.Eph == "" {
		if o.ServerKey == nil {
			return nil, nil
		}
		return nil, fmt.Errorf("%w: its welcome carries no proof", ErrServerUnproven)
	}
	shared, serverShare, err := parseShare(o.private, w.Eph)
	if err != nil {
		return nil, unproven(err)
	}
	signed := transcript(o.hello, serverShare, w.SessionID, w.PeerID)
	if o.ServerKey != nil {
		proof, err := hex.DecodeString(w.Proof)
		if err != nil || len(o.ServerKey) != ed25519.PublicKeySize || !ed25519.Verify(o.ServerKey, signed, proof) {
			clear(shared)
			return nil, fmt.Errorf("%w: its proof does not verify", ErrServerUnproven)
		}
	}
	salt := sha256.Sum256(signed)
	return &Share{Shared: shared, Salt: salt[:]}, nil
}

// answers the hello's key share, eph, if it has one of the right shape
func (t Terms) agree(hello []byte, eph string, w *Welcome) error {
	if t.Agree == nil || len(eph) != hex.EncodedLen(shareSize) {
		return nil
	}
	if _, err := hex.DecodeString(eph); err != nil {
		return nil
	}
	private, err := newShare()
	if err != nil {
		return err
	}
	return t.answerShare(private, hello, eph, w)
}

func (t Terms) answerShare(private *ecdh.PrivateKey, hello []byte, eph string, w *Welcome) error {
	shared, _, err := parseShare(private, eph)
	if err != nil {
		return err
	}
	serverShare := private.PublicKey().Bytes()
	signed := transcript(hello, serverShare, w.SessionID, w.PeerID)
	salt := sha256.Sum256(signed)
	share := &Share{Shared: shared, Salt: salt[:]}
	defer share.Wipe()
	if !t.Agree(share) {
		return nil
	}
	w.Eph = hex.EncodeToString(serverShare)
	if t.Identity != nil {
		w.Proof = hex.EncodeToString(ed25519.Sign(t.Identity, signed))
	}
	return nil
}
