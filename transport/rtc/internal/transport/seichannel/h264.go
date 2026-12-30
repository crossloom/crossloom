package seichannel

import (
	"bytes"
	"encoding/hex"
	"errors"
)

var ErrInvalidH264Constant = errors.New("invalid hardcoded h264 constant")

var (
	ErrSEIPayloadTruncated = errors.New("sei payload truncated")
	ErrSEIValueTruncated   = errors.New("sei value truncated")

	videoSEIUUID = [16]byte{
		0x5d, 0xc0, 0x3b, 0xa8,
		0x45, 0x0f,
		0x4b, 0x55,
		0x9a, 0x77,
		0x1f, 0x91, 0x6c, 0x5b, 0x07, 0x39,
	}
	baseSPS = mustDecodeHex("6742c00addec0440000003004000000300a3c489e0")
	basePPS = mustDecodeHex("68ce0fc8")
	baseIDR = mustDecodeHex("6588843a2628000902e0")
)

// how many payload bytes one SEI NAL carries before the next payload starts a
// new one
const seiNALBudget = 1000

func buildVideoAccessUnitInto(dst []byte, payloads [][]byte) []byte {
	want := len(baseSPS) + len(basePPS) + len(baseIDR) + 64
	for _, payload := range payloads {
		want += len(payload) + len(payload)/2 + 32
	}
	var out []byte
	if cap(dst) < want {
		out = make([]byte, 0, want)
	} else {
		out = dst[:0]
	}
	out = appendStartCode(out, baseSPS)
	out = appendStartCode(out, basePPS)
	for len(payloads) > 0 {
		var group [][]byte
		group, payloads = nextSEIGroup(payloads)
		out = appendSEINAL(out, group)
	}
	out = appendStartCode(out, baseIDR)
	return out
}

// takes the payloads of the next SEI NAL: as many as fit the budget, and never
// fewer than one
func nextSEIGroup(payloads [][]byte) ([][]byte, [][]byte) {
	size, n := 0, 0
	for _, payload := range payloads {
		if n > 0 && size+len(payload) > seiNALBudget {
			break
		}
		size += len(payload)
		n++
	}
	return payloads[:n], payloads[n:]
}

// writes one SEI NAL carrying every payload of the group as a
// user-data-unregistered message
func appendSEINAL(dst []byte, payloads [][]byte) []byte {
	dst = append(dst, 0x00, 0x00, 0x00, 0x01, 0x06)
	zeroCount := 0
	for _, payload := range payloads {
		dst = appendEscapedSEIMessage(dst, payload, &zeroCount)
	}
	return appendEscapedByte(dst, 0x80, &zeroCount)
}

func appendEscapedSEIMessage(dst, payload []byte, zeroCount *int) []byte {
	dst = appendEscapedSEIValue(dst, 5, zeroCount)
	dst = appendEscapedSEIValue(dst, len(videoSEIUUID)+len(payload), zeroCount)
	dst = appendEscapedBytes(dst, videoSEIUUID[:], zeroCount)
	return appendEscapedBytes(dst, payload, zeroCount)
}

func appendEscapedSEIValue(dst []byte, value int, zeroCount *int) []byte {
	for value >= 0xff {
		dst = appendEscapedByte(dst, 0xff, zeroCount)
		value -= 0xff
	}
	return appendEscapedByte(dst, byte(value), zeroCount)
}

func appendEscapedBytes(dst, src []byte, zeroCount *int) []byte {
	for _, value := range src {
		dst = appendEscapedByte(dst, value, zeroCount)
	}
	return dst
}

func appendEscapedByte(dst []byte, value byte, zeroCount *int) []byte {
	if *zeroCount >= 2 && value <= 0x03 {
		dst = append(dst, 0x03)
		*zeroCount = 0
	}
	dst = append(dst, value)
	if value == 0 {
		*zeroCount++
	} else {
		*zeroCount = 0
	}
	return dst
}

func extractTransportSEI(rbsp []byte) ([][]byte, error) {
	data := unescapeRBSP(rbsp)
	out := make([][]byte, 0, 1)

	for pos := 0; pos < len(data); {
		if data[pos] == 0x80 && pos == len(data)-1 {
			break
		}

		payloadType, next, err := consumeSEIValue(data, pos)
		if err != nil {
			return nil, err
		}
		pos = next

		payloadSize, next, err := consumeSEIValue(data, pos)
		if err != nil {
			return nil, err
		}
		pos = next

		if pos+payloadSize > len(data) {
			return nil, ErrSEIPayloadTruncated
		}

		payload := data[pos : pos+payloadSize]
		pos += payloadSize

		if payloadType != 5 || len(payload) < len(videoSEIUUID) {
			continue
		}
		if !bytes.Equal(payload[:len(videoSEIUUID)], videoSEIUUID[:]) {
			continue
		}

		frame := make([]byte, len(payload)-len(videoSEIUUID))
		copy(frame, payload[len(videoSEIUUID):])
		out = append(out, frame)
	}

	return out, nil
}

func consumeSEIValue(data []byte, pos int) (int, int, error) {
	value := 0
	for {
		if pos >= len(data) {
			return 0, pos, ErrSEIValueTruncated
		}
		b := int(data[pos])
		pos++
		value += b
		if b != 0xff {
			return value, pos, nil
		}
	}
}

func appendStartCode(dst, nalu []byte) []byte {
	dst = append(dst, 0x00, 0x00, 0x00, 0x01)
	return append(dst, nalu...)
}

func unescapeRBSP(rbsp []byte) []byte {
	out := make([]byte, 0, len(rbsp))
	for i, b := range rbsp {
		if i >= 2 && b == 0x03 && rbsp[i-1] == 0x00 && rbsp[i-2] == 0x00 {
			continue
		}
		out = append(out, b)
	}
	return out
}

func mustDecodeHex(value string) []byte {
	data, err := hex.DecodeString(value)
	if err != nil {
		panic(errors.Join(ErrInvalidH264Constant, err))
	}
	return data
}
