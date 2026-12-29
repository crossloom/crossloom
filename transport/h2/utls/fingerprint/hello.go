package main

import (
	"bytes"
	"cmp"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"

	"golang.org/x/crypto/cryptobyte"

	"github.com/crossloom/crossloom/transport/h2/utls/profile"
)

type hello struct {
	ciphers    []profile.Hex
	extensions []profile.Extension
	reused     bool // x25519 key
	aead       profile.Hex
	ech        int // payload without the tag
	ticket     int // length
	hasTicket  bool
}

func grease(v uint16) uint16 {
	if v&0x0f0f == 0x0a0a && v>>8 == v&0xff {
		return profile.Grease
	}
	return v
}

func parse(b []byte) (*hello, error) {
	bad := errors.New("malformed client hello")
	s := cryptobyte.String(b)
	var ciphers, compression, exts, session cryptobyte.String
	if !s.Skip(4+2+32) || !s.ReadUint8LengthPrefixed(&session) || !s.ReadUint16LengthPrefixed(&ciphers) ||
		!s.ReadUint8LengthPrefixed(&compression) || !s.ReadUint16LengthPrefixed(&exts) || !s.Empty() {
		return nil, bad
	}
	h := &hello{}
	for !ciphers.Empty() {
		var c uint16
		if !ciphers.ReadUint16(&c) {
			return nil, bad
		}
		h.ciphers = append(h.ciphers, profile.Hex(grease(c)))
	}
	for !exts.Empty() {
		var id uint16
		var d cryptobyte.String
		if !exts.ReadUint16(&id) || !exts.ReadUint16LengthPrefixed(&d) {
			return nil, bad
		}
		if err := h.add(grease(id), d); err != nil {
			return nil, fmt.Errorf("extension %04x: %w", id, err)
		}
	}
	return h, nil
}

func (h *hello) add(id uint16, d []byte) error {
	e := profile.Extension{ID: profile.Hex(id)}
	short := errors.New("too short")
	switch id {
	case profile.Grease, profile.ExtSNI:
	case profile.ExtTicket:
		h.hasTicket = true
	case profile.ExtPSK:
		if len(d) < 4 {
			return short
		}
		h.ticket = int(binary.BigEndian.Uint16(d[2:]))
		return nil // depends on the connection
	case profile.ExtECH:
		// type, kdf, aead, config id, key, payload
		if len(d) < 8 {
			return short
		}
		h.aead = profile.Hex(binary.BigEndian.Uint16(d[3:]))
		at := 8 + int(binary.BigEndian.Uint16(d[6:]))
		if len(d) < at+2 {
			return short
		}
		h.ech = int(binary.BigEndian.Uint16(d[at:])) - 16
	case profile.ExtKeyShare:
		var groups, last []byte
		for p := d[2:]; len(p) >= 4; {
			n := 4 + int(binary.BigEndian.Uint16(p[2:]))
			if len(p) < n {
				return short
			}
			key := p[4:n]
			groups = binary.BigEndian.AppendUint16(groups, grease(binary.BigEndian.Uint16(p)))
			h.reused = h.reused || len(key) == 32 && bytes.HasSuffix(last, key)
			last, p = key, p[n:]
		}
		e.Data = hex.EncodeToString(groups)
	default:
		d = slices.Clone(d)
		switch id {
		case 10, 13: // lists after a two byte length
			for i := 2; i+2 <= len(d); i += 2 {
				binary.BigEndian.PutUint16(d[i:], grease(binary.BigEndian.Uint16(d[i:])))
			}
		case 43: // after one byte
			for i := 1; i+2 <= len(d); i += 2 {
				binary.BigEndian.PutUint16(d[i:], grease(binary.BigEndian.Uint16(d[i:])))
			}
		}
		e.Data = hex.EncodeToString(d)
	}
	h.extensions = append(h.extensions, e)
	return nil
}

// what the hellos have in common
func describe(all []*hello) (*profile.Profile, error) {
	p := &profile.Profile{Ciphers: all[0].ciphers, ReuseX25519: all[0].reused}
	without := func(h *hello) []profile.Extension {
		return slices.DeleteFunc(slices.Clone(h.extensions), func(e profile.Extension) bool { return e.ID == profile.ExtTicket })
	}
	resumed := 0
	for _, h := range all {
		if !slices.Equal(h.ciphers, p.Ciphers) || h.reused != p.ReuseX25519 {
			return nil, errors.New("ciphers or key shares differ between connections")
		}
		if !slices.Equal(without(h), without(all[0])) {
			p.Shuffle = true
		}
		if h.ticket > 0 {
			resumed++
			p.TicketWithPSK = h.hasTicket
		} else if p.Extensions == nil {
			p.Extensions = slices.Clone(h.extensions)
		}
		p.ECH.AEADs = union(p.ECH.AEADs, []profile.Hex{h.aead})
		p.ECH.Lengths = union(p.ECH.Lengths, []uint16{uint16(h.ech)})
	}
	if resumed == 0 || p.Extensions == nil {
		return nil, errors.New("both new and resumed sessions are needed")
	}
	if !p.Shuffle {
		return p, nil
	}
	// any order will do, but always the same one
	order := func(h *hello) []profile.Extension {
		e := slices.Clone(h.extensions)
		m := e[1 : len(e)-1]
		slices.SortFunc(m, func(a, b profile.Extension) int { return cmp.Compare(a.ID, b.ID) })
		return e
	}
	for _, h := range all {
		if !slices.Equal(order(h), order(all[0])) {
			return nil, errors.New("extensions differ between connections")
		}
	}
	p.Extensions = order(all[0])
	return p, nil
}

func union[T cmp.Ordered](a, b []T) []T {
	a = append(slices.Clone(a), b...)
	slices.Sort(a)
	return slices.Compact(a)
}
