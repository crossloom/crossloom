package vp8channel

import (
	"crypto/rand"
	"encoding/binary"
	"hash/crc32"
	"time"

	"github.com/crossloom/crossloom/transport/rtc/internal/transport"
	"github.com/crossloom/crossloom/transport/rtc/internal/transport/common"
)

// epoch header construction and parsing

func buildEpochHeader(token, src uint32) [epochHdrLen]byte {
	return buildEpochHeaderTo(token, src, 0)
}

// builds a frame header addressed to a specific destination epoch. dst==0 means
// broadcast (every participant accepts it)
func buildEpochHeaderTo(token, src, dst uint32) [epochHdrLen]byte {
	var hdr [epochHdrLen]byte
	copy(hdr[:], vp8Keepalive)
	binary.BigEndian.PutUint32(hdr[tokenOff:srcOff], token)
	binary.BigEndian.PutUint32(hdr[srcOff:dstOff], src)
	binary.BigEndian.PutUint32(hdr[dstOff:crcOff], dst)
	binary.BigEndian.PutUint32(hdr[crcOff:epochHdrLen], epochCRC(token, src, dst))
	return hdr
}

func epochCRC(token, src, dst uint32) uint32 {
	var buf [12]byte
	binary.BigEndian.PutUint32(buf[0:4], token)
	binary.BigEndian.PutUint32(buf[4:8], src)
	binary.BigEndian.PutUint32(buf[8:12], dst)
	return crc32.ChecksumIEEE(buf[:])
}

// returns (token, src, dst, ok). ok is false when the frame is too short or the
// CRC does not validate
func parseEpochHeader(frame []byte) (uint32, uint32, uint32, bool) {
	if len(frame) < epochHdrLen {
		return 0, 0, 0, false
	}
	token := binary.BigEndian.Uint32(frame[tokenOff:srcOff])
	src := binary.BigEndian.Uint32(frame[srcOff:dstOff])
	dst := binary.BigEndian.Uint32(frame[dstOff:crcOff])
	gotCRC := binary.BigEndian.Uint32(frame[crcOff:epochHdrLen])
	return token, src, dst, gotCRC == epochCRC(token, src, dst)
}

// derives a per-session token so multiple pairs in the same SFU room (e.g.
// concurrent e2e runs or real multi-tenant usage) do not accept each other's
// VP8/KCP frames
func channelBindingToken(cfg transport.Config) uint32 {
	return common.BindingToken(cfg.ChannelID, cfg.RoomURL)
}

func randomEpoch() uint32 {
	var b [4]byte
	if _, err := rand.Read(b[:]); err != nil {
		// rand.Read on Linux essentially never fails; fall back to a
		// time-derived value rather than panic
		e := uint32(time.Now().UnixNano()) & ^controlEpochFlag
		if e == 0 {
			e = 1
		}
		return e
	}
	// mask off the high bit: data epochs must not collide with control epochs
	e := binary.BigEndian.Uint32(b[:]) & ^controlEpochFlag
	if e == 0 {
		e = 1
	}
	return e
}

// returns the frame header used to tag every KCP packet sent in the current
// local session
func (p *streamTransport) epochHeader() [epochHdrLen]byte {
	return buildEpochHeader(p.bindingToken, p.localEpochValue())
}

// derives the control-plane epoch live from the current data epoch
func (p *streamTransport) controlEpochValue() uint32 {
	return p.localEpochValue() | controlEpochFlag
}

// builds the epoch header for the control-plane track
func (p *streamTransport) controlEpochHeader() [epochHdrLen]byte {
	return buildEpochHeader(p.bindingToken, p.controlEpochValue())
}

// picks a fresh local epoch and returns its header
func (p *streamTransport) rotateEpochHeader() [epochHdrLen]byte {
	p.epochMu.Lock()
	for {
		next := randomEpoch()
		if next != p.localEpoch {
			p.localEpoch = next
			break
		}
	}
	epoch := p.localEpoch
	p.epochMu.Unlock()
	return buildEpochHeader(p.bindingToken, epoch)
}

func (p *streamTransport) localEpochValue() uint32 {
	p.epochMu.RLock()
	defer p.epochMu.RUnlock()
	return p.localEpoch
}
