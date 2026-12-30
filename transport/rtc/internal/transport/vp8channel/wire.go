package vp8channel

import (
	"bytes"
	"encoding/binary"
)

// a minimal valid VP8 keyframe
var vp8Keepalive = []byte{
	0x30, 0x01, 0x00, 0x9d, 0x01, 0x2a, 0x10, 0x00,
	0x10, 0x00, 0x00, 0x47, 0x08, 0x85, 0x85, 0x88,
	0x99, 0x84, 0x88, 0xfc,
}

// KCP data frames are disguised as valid VP8 frames so Telemost SFU lets them
// through
const (
	tokenOff    = 20
	srcOff      = 24
	dstOff      = 28
	crcOff      = 32
	epochHdrLen = 36
	// marks an epoch as belonging to the control-plane KCP session
	controlEpochFlag uint32 = 0x80000000
)

// prefixes a VP8 sample that carries several length-prefixed KCP packets
// instead of a single one
var kcpBatchMagic = [4]byte{'O', 'L', 'K', 'B'}

func deliverKCPPayload(rt *kcpRuntime, payload []byte) {
	if rt == nil || len(payload) == 0 {
		return
	}
	splitKCPPayload(payload, rt.deliver)
}

func splitKCPPayload(payload []byte, deliver func([]byte)) {
	if len(payload) < len(kcpBatchMagic) ||
		!bytes.Equal(payload[:len(kcpBatchMagic)], kcpBatchMagic[:]) {
		deliver(payload)
		return
	}

	rest := payload[len(kcpBatchMagic):]
	for len(rest) > 0 {
		if len(rest) < 2 {
			return
		}
		size := int(binary.BigEndian.Uint16(rest[:2]))
		rest = rest[2:]
		if size == 0 || len(rest) < size {
			return
		}
		deliver(rest[:size])
		rest = rest[size:]
	}
}
