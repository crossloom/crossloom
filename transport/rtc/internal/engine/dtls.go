package engine

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math/rand/v2"

	"github.com/pion/dtls/v3"
	"github.com/pion/dtls/v3/pkg/protocol/handshake"
	"github.com/pion/webrtc/v4"
)

// whose ClientHello a session shows. empty is pion's own
type DTLSProfile string

const (
	DTLSProfileOff DTLSProfile = "off"
	// chrome 138 without the five cipher suites pion does not have: c009,
	// c013, 009c, 002f, 0035
	DTLSProfileChrome138CompatV1 DTLSProfile = "chrome-linux-138-compat-v1"
)

var ErrUnknownProfile = errors.New("dtls: unknown profile")

// a server may choose any of the suites, so there is none pion can not do
var chrome138Suites = []uint16{0xc02b, 0xc02f, 0xcca9, 0xcca8, 0xc00a, 0xc014}

// chrome puts them in a new order in every handshake
var chrome138Extensions = [...]string{
	"\xff\x01\x00\x01\x00",                             // renegotiation info
	"\x00\x0a\x00\x08\x00\x06\x00\x1d\x00\x17\x00\x18", // groups
	"\x00\x0d\x00\x14\x00\x12\x04\x03\x08\x04\x04\x01\x05\x03\x08\x05\x05\x01\x08\x06\x06\x01\x02\x01", // signatures
	"\x00\x0e\x00\x09\x00\x06\x00\x01\x00\x08\x00\x07\x00",                                             // srtp
	"\x00\x0b\x00\x02\x01\x00", // point formats
	"\x00\x17\x00\x00",         // extended master secret
}

// those of the srtp extension
var chrome138SRTP = []dtls.SRTPProtectionProfile{
	dtls.SRTP_AES128_CM_HMAC_SHA1_80, dtls.SRTP_AEAD_AES_256_GCM, dtls.SRTP_AEAD_AES_128_GCM,
}

func ValidateDTLSProfile(profile DTLSProfile) error {
	switch profile {
	case "", DTLSProfileOff, DTLSProfileChrome138CompatV1:
		return nil
	}
	return fmt.Errorf("%w: %q", ErrUnknownProfile, string(profile))
}

type chromeHello struct{ handshake.MessageClientHello }

func (m *chromeHello) Marshal() ([]byte, error) {
	random := m.Random.MarshalFixed()
	b := []byte{0xfe, 0xfd}
	b = append(b, random[:]...)
	b = append(append(b, byte(len(m.SessionID))), m.SessionID...)
	b = append(append(b, byte(len(m.Cookie))), m.Cookie...)
	b = binary.BigEndian.AppendUint16(b, uint16(2*len(chrome138Suites)))
	for _, s := range chrome138Suites {
		b = binary.BigEndian.AppendUint16(b, s)
	}
	b = append(b, 1, 0) // no compression

	// the second hello, with the cookie, has the random and the order of the
	// first
	order := chrome138Extensions
	rand.New(rand.NewChaCha8(random)).Shuffle(len(order), func(i, j int) {
		order[i], order[j] = order[j], order[i]
	})
	at := len(b)
	b = append(b, 0, 0)
	for _, e := range order {
		b = append(b, e...)
	}
	binary.BigEndian.PutUint16(b[at:], uint16(len(b)-at-2))
	return b, nil
}

func ApplyDTLSProfile(settings *webrtc.SettingEngine, profile DTLSProfile) error {
	if err := ValidateDTLSProfile(profile); err != nil {
		return err
	}
	if profile == DTLSProfileChrome138CompatV1 {
		settings.SetDTLSClientHelloMessageHook(func(ch handshake.MessageClientHello) handshake.Message {
			return &chromeHello{ch}
		})
		settings.SetSRTPProtectionProfiles(chrome138SRTP...)
	}
	return nil
}
