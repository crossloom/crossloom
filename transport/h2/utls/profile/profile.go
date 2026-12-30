// package profile holds what browsers send over tls and http/2. the json files
// are recorded from real browsers by ../fingerprint
package profile

import (
	"embed"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math/rand/v2"

	tls "github.com/refraction-networking/utls"
)

//go:embed *.json
var files embed.FS

type Profile struct {
	Version string `json:"version"`

	Ciphers    []Hex       `json:"ciphers"`
	Extensions []Extension `json:"extensions"`
	// a new order of extensions in every hello
	Shuffle bool `json:"shuffle"`
	// one x25519 key for both of its key shares
	ReuseX25519 bool `json:"reuse_x25519"`
	// keeps the empty session_ticket extension when resuming
	TicketWithPSK bool `json:"ticket_with_psk"`
	ECH           ECH  `json:"ech"`

	Settings []Setting `json:"settings"`
	// window updates for the connection, sent with the settings, and for a
	// stream, sent with its headers
	Window       uint32 `json:"window"`
	StreamWindow uint32 `json:"stream_window"`
	// received bytes after which they are updated
	WindowUpdate uint32 `json:"window_update"`
	StreamUpdate uint32 `json:"stream_update"`
	Weight       uint8  `json:"weight"`
	Exclusive    bool   `json:"exclusive"`
	// of a post request. {host}, {path} and {length} are replaced
	Headers [][2]string `json:"headers"`
	// largest data frame
	Chunk int `json:"chunk"`
}

// two bytes
type Hex uint16

func (h Hex) MarshalText() ([]byte, error) { return fmt.Appendf(nil, "%04x", uint16(h)), nil }
func (h *Hex) UnmarshalText(b []byte) error {
	_, err := fmt.Sscanf(string(b), "%04x", (*uint16)(h))
	return err
}

// grease values are 0a0a
type Extension struct {
	ID   Hex    `json:"id"`
	Data string `json:"data,omitempty"`
}

// a grease encrypted_client_hello
type ECH struct {
	AEADs []Hex `json:"aeads"`
	// payload lengths without the tag, one is picked at random
	Lengths []uint16 `json:"lengths,omitempty"`
	// or the payload is as long as a real one: this and the extensions for
	// resuming, padded to 32
	Base uint16 `json:"base,omitempty"`
}

type Setting struct {
	ID    uint16 `json:"id"`
	Value uint32 `json:"value"`
}

const (
	Grease       = tls.GREASE_PLACEHOLDER
	ExtSNI       = 0
	ExtTicket    = 35
	ExtPSK       = 41
	ExtKeyShare  = 51
	ExtECH       = 0xfe0d
	TicketLength = 4  // of the empty extension
	PSKLength    = 47 // without the ticket
)

func Load(browser string) (*Profile, error) {
	b, err := files.ReadFile(browser + ".json")
	if err != nil {
		return nil, fmt.Errorf("no profile of browser %q", browser)
	}
	p := &Profile{}
	return p, json.Unmarshal(b, p)
}

// Setting is what the browser announces, or what the rfc has as default
func (p *Profile) Setting(id uint16, or uint32) uint32 {
	for _, s := range p.Settings {
		if s.ID == id {
			return s.Value
		}
	}
	return or
}

// Hello is the client hello. ticket is the length of the session ticket to
// resume with, or 0
func (p *Profile) Hello(ticket int) (*tls.ClientHelloSpec, error) {
	s := &tls.ClientHelloSpec{
		TLSVersMin: tls.VersionTLS12, TLSVersMax: tls.VersionTLS13,
		CompressionMethods: []byte{0},
	}
	for _, c := range p.Ciphers {
		s.CipherSuites = append(s.CipherSuites, uint16(c))
	}
	for _, e := range p.Extensions {
		if e.ID == ExtTicket && ticket > 0 && !p.TicketWithPSK {
			continue
		}
		x, err := p.extension(e, ticket)
		if err != nil {
			return nil, fmt.Errorf("extension %04x: %w", uint16(e.ID), err)
		}
		s.Extensions = append(s.Extensions, x)
	}
	if p.Shuffle {
		// grease stays first and last
		m := s.Extensions[1 : len(s.Extensions)-1]
		rand.Shuffle(len(m), func(i, j int) { m[i], m[j] = m[j], m[i] })
	}
	if ticket > 0 {
		s.Extensions = append(s.Extensions, &tls.UtlsPreSharedKeyExtension{})
	}
	return s, nil
}

func (p *Profile) extension(e Extension, ticket int) (tls.TLSExtension, error) {
	switch e.ID {
	case Grease:
		return &tls.UtlsGREASEExtension{}, nil
	case ExtSNI:
		return &tls.SNIExtension{}, nil
	case ExtECH:
		return p.ech(ticket), nil
	}
	data, err := hex.DecodeString(e.Data)
	if err != nil {
		return nil, err
	}
	if e.ID == ExtKeyShare {
		return p.keyShare(data), nil
	}
	x := tls.ExtensionFromID(uint16(e.ID))
	w, ok := x.(tls.TLSExtensionWriter)
	if !ok {
		return &tls.GenericExtension{Id: uint16(e.ID), Data: data}, nil
	}
	_, err = w.Write(data)
	return x, err
}

// data is the list of groups
func (p *Profile) keyShare(data []byte) tls.TLSExtension {
	var shares []tls.KeyShare
	for ; len(data) >= 2; data = data[2:] {
		g := tls.CurveID(uint16(data[0])<<8 | uint16(data[1]))
		n := len(shares)
		switch {
		case g == Grease:
			shares = append(shares, tls.KeyShare{Group: g, Data: []byte{0}})
		case p.ReuseX25519 && g == tls.X25519 && n > 0 && shares[n-1].Group == tls.X25519MLKEM768:
			shares = append(shares[:n-1], tls.ReuseHybridAndClassicalKeyShares(shares[n-1], tls.KeyShare{Group: g})...)
		default:
			shares = append(shares, tls.KeyShare{Group: g})
		}
	}
	return &tls.KeyShareExtension{KeyShares: shares}
}

func (p *Profile) ech(ticket int) tls.TLSExtension {
	x := &tls.GREASEEncryptedClientHelloExtension{CandidatePayloadLens: p.ECH.Lengths}
	for _, a := range p.ECH.AEADs {
		x.CandidateCipherSuites = append(x.CandidateCipherSuites, tls.HPKESymmetricCipherSuite{KdfId: 1, AeadId: uint16(a)})
	}
	if p.ECH.Base > 0 {
		x.CandidatePayloadLens = []uint16{ECHLength(int(p.ECH.Base), ticket)}
	}
	return x
}

func ECHLength(base, ticket int) uint16 {
	n := base + TicketLength
	if ticket > 0 {
		n = base + PSKLength + ticket
	}
	return uint16((n + 31) / 32 * 32)
}
