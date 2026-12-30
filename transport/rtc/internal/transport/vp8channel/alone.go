package vp8channel

import (
	"bytes"
	"encoding/binary"
	"hash/crc32"
)

// a frame goes out in some fifty RTP packets, and to its receiver it was all of
// them or nothing

const (
	// token, src and dst with their CRC, as the epoch header has them
	addressLen = epochHdrLen - tokenOff
	// the address as an entry of a batch
	addressEntryLen = batchLenLen + addressLen + wireCRCLen
)

func appendAddressEntry(dst, address []byte) []byte {
	dst = binary.BigEndian.AppendUint16(dst, addressLen+wireCRCLen)
	dst = append(dst, address...)
	return binary.BigEndian.AppendUint32(dst, crc32.Checksum(address, crcTable))
}

// what follows the magic of a batch, of KCP packets or of datagrams
func batchEntries(payload []byte) ([]byte, bool) {
	if bytes.HasPrefix(payload, kcpBatchMagic[:]) || bytes.HasPrefix(payload, datagramBatchMagic[:]) {
		return payload[len(kcpBatchMagic):], true
	}
	return nil, false
}

// the length of the first entry with the prefix that says it, 0 where no whole
// entry is
func entryLen(entries []byte) int {
	if len(entries) < batchLenLen {
		return 0
	}
	size := batchLenLen + int(binary.BigEndian.Uint16(entries))
	if size == batchLenLen || size > len(entries) {
		return 0
	}
	return size
}

// says where each RTP packet's share of a sample ends, with first bytes of it
// at most in the first packet and rest in the others
func shares(sample []byte, batch, end, first, rest int) ([]int, bool) {
	if ends := sharesOfBatch(sample, batch, end, first, rest-addressEntryLen); ends != nil {
		return ends, true
	}
	var ends []int
	for at := min(first, len(sample)); ; at = min(at+rest, len(sample)) {
		ends = append(ends, at)
		if at == len(sample) {
			return ends, false
		}
	}
}

func sharesOfBatch(sample []byte, batch, end, first, rest int) []int {
	entries, ok := batchEntries(sample[batch:end])
	if !ok {
		return nil
	}
	behind := len(sample) - end
	first, rest = first-behind, rest-behind
	if end-len(entries) > first {
		return nil // a keyframe is padded in front of its batch
	}
	var ends []int
	start, room := 0, first
	for at := end - len(entries); at < end; {
		size := entryLen(sample[at:end])
		if size == 0 {
			return nil
		}
		if at+size-start > room {
			ends = append(ends, at)
			start, room = at, rest
		}
		if size > room {
			return nil
		}
		at += size
	}
	return append(ends, len(sample))
}

// reads an RTP packet's share of a frame that opens with the frame's address
func readAlone(dst, share []byte) []byte {
	if !readsAlone(share) {
		return nil
	}
	entries := share[addressEntryLen:]
	magic := kcpBatchMagic
	if _, ok := splitDatagramPayload(entries[batchLenLen:]); ok {
		magic = datagramBatchMagic
	}
	dst = append(dst[:0], vp8Keepalive...)
	dst = append(dst, share[batchLenLen:batchLenLen+addressLen]...)
	dst = append(dst, magic[:]...)
	return append(dst, entries...)
}

// reports whether a share opens with the frame's address and holds whole
// entries behind it and nothing else
func readsAlone(share []byte) bool {
	return opensWithAddress(share) && wholeEntries(share[addressEntryLen:])
}

func opensWithAddress(share []byte) bool {
	if len(share) < addressEntryLen || binary.BigEndian.Uint16(share) != addressLen+wireCRCLen {
		return false
	}
	address := share[batchLenLen : batchLenLen+addressLen]
	return crc32.ChecksumIEEE(address[:addressLen-4]) == binary.BigEndian.Uint32(address[addressLen-4:])
}

// reads the first share of a frame, in the transport's layout
func readFirst(share []byte) ([]byte, bool) {
	if len(share) < epochHdrLen {
		return nil, true
	}
	entries, ok := batchEntries(share[epochHdrLen:])
	switch {
	case !ok:
		return nil, true
	case wholeEntries(entries):
		return share, false
	default:
		return nil, len(entries) > 0
	}
}

// reports whether entries are one or more of a batch's and nothing else
func wholeEntries(entries []byte) bool {
	if len(entries) == 0 {
		return false
	}
	for len(entries) > 0 {
		size := entryLen(entries)
		if size == 0 {
			return false
		}
		entries = entries[size:]
	}
	return true
}
