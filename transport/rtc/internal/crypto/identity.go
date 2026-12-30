package crypto

import (
	"crypto/ed25519"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
)

var ErrIdentity = errors.New("not 64 hex characters")

// reads a server identity from its seed, 64 hex characters
func ParseIdentity(seedHex string) (ed25519.PrivateKey, error) {
	seed, err := decode32(seedHex)
	if err != nil {
		return nil, fmt.Errorf("server identity: %w", err)
	}
	defer clear(seed)
	return ed25519.NewKeyFromSeed(seed), nil
}

// reads a server's public key, 64 hex characters
func ParseServerKey(keyHex string) (ed25519.PublicKey, error) {
	key, err := decode32(keyHex)
	if err != nil {
		return nil, fmt.Errorf("server key: %w", err)
	}
	return ed25519.PublicKey(key), nil
}

// the public half of identity as a link carries it
func PublicHex(identity ed25519.PrivateKey) string {
	public, ok := identity.Public().(ed25519.PublicKey)
	if !ok {
		return ""
	}
	return hex.EncodeToString(public)
}

func decode32(text string) ([]byte, error) {
	raw, err := hex.DecodeString(strings.TrimSpace(text))
	if err != nil || len(raw) != ed25519.SeedSize {
		return nil, ErrIdentity
	}
	return raw, nil
}

func LoadIdentityFile(path string) (ed25519.PrivateKey, error) {
	data, err := os.ReadFile(path) // #nosec G304 -- an explicit path in the user's config file
	if errors.Is(err, fs.ErrNotExist) {
		if createErr := createIdentityFile(path); createErr != nil {
			return nil, createErr
		}
		data, err = os.ReadFile(path) // #nosec G304 -- as above
	}
	if err != nil {
		return nil, fmt.Errorf("read identity file: %w", err)
	}
	identity, err := ParseIdentity(string(data))
	if err != nil {
		return nil, fmt.Errorf("identity file %s: %w", path, err)
	}
	return identity, nil
}

func createIdentityFile(path string) error {
	var seed [ed25519.SeedSize]byte
	if _, err := rand.Read(seed[:]); err != nil {
		return fmt.Errorf("draw identity: %w", err)
	}
	defer clear(seed[:])
	tmp, err := os.CreateTemp(filepath.Dir(path), ".identity-*") // mode 0600
	if err != nil {
		return fmt.Errorf("create identity file: %w", err)
	}
	defer func() { _ = os.Remove(tmp.Name()) }()
	_, writeErr := tmp.WriteString(hex.EncodeToString(seed[:]) + "\n")
	if err := errors.Join(writeErr, tmp.Sync(), tmp.Close()); err != nil {
		return fmt.Errorf("write identity file: %w", err)
	}
	if linkErr := os.Link(tmp.Name(), path); linkErr != nil && !errors.Is(linkErr, fs.ErrExist) {
		return fmt.Errorf("create identity file: %w", linkErr)
	}
	return nil
}
