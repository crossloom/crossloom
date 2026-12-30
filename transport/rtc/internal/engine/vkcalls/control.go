package vkcalls

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"sort"
)

// the producer control route is a small MessagePack subset over the
// producerCommand data channel, per the SDK bundle
var (
	ErrRegistryShort  = errors.New("vkcalls: producerNotification shorter than its header")
	ErrRegistryShape  = errors.New("vkcalls: producerNotification registry is not a one-entry map")
	ErrLayoutNoStream = errors.New("vkcalls: layout update without any registry stream")
	ErrLayoutKeyLong  = errors.New("vkcalls: registry stream key exceeds the fixstr bound")
	ErrLayoutTooMany  = errors.New("vkcalls: layout update exceeds the array16 bound")
	ErrNotRegistry    = errors.New("vkcalls: frame is not a registry update")
)

// the leading byte of kind-1 producerNotification frames
const registryKind = 1

// maps SFU stream descriptions to the compact ids this consumer must address
// them by in update-display-layout
type Registry map[string]uint32

func ParseRegistry(frame []byte) (Registry, error) {
	if len(frame) == 0 {
		return nil, ErrRegistryShort
	}
	if frame[0] != registryKind {
		return nil, ErrNotRegistry
	}
	if len(frame) < 4 {
		return nil, ErrRegistryShort
	}
	var count, pos int
	switch {
	case frame[1]&0xF0 == 0x80: // fixmap
		count, pos = int(frame[1]&0x0F), 2
	case frame[1] == 0xDE: // map16
		count, pos = int(binary.BigEndian.Uint16(frame[2:4])), 4
	default:
		return nil, ErrRegistryShape
	}
	out := make(Registry, count)
	for range count {
		key, next, err := readRegistryKey(frame, pos)
		if err != nil {
			return nil, err
		}
		id, after, err := readRegistryID(frame, next)
		if err != nil {
			return nil, err
		}
		out[key], pos = id, after
	}
	return out, nil
}

func readRegistryKey(frame []byte, pos int) (string, int, error) {
	if pos >= len(frame) {
		return "", 0, ErrRegistryShort
	}
	if frame[pos]&0xE0 != 0xA0 {
		return "", 0, ErrRegistryShape
	}
	end := pos + 1 + int(frame[pos]&0x1F)
	if end > len(frame) {
		return "", 0, ErrRegistryShort
	}
	return string(frame[pos+1 : end]), end, nil
}

func readRegistryID(frame []byte, pos int) (uint32, int, error) {
	if pos >= len(frame) {
		return 0, 0, ErrRegistryShort
	}
	marker, rest := frame[pos], frame[pos+1:]
	switch {
	case marker < 0x80:
		return uint32(marker), pos + 1, nil
	case marker == 0xCC && len(rest) >= 1:
		return uint32(rest[0]), pos + 2, nil
	case marker == 0xCD && len(rest) >= 2:
		return uint32(binary.BigEndian.Uint16(rest)), pos + 3, nil
	case marker == 0xCE && len(rest) >= 4:
		return binary.BigEndian.Uint32(rest), pos + 5, nil
	case marker >= 0xCC && marker <= 0xCE:
		return 0, 0, ErrRegistryShort
	default:
		return 0, 0, ErrRegistryShape
	}
}

// one stream subscription: the tile priority and the size the consumer displays
// it at
type LayoutEntry struct {
	Key       string
	Compact   uint32
	ByCompact bool
	Stop      bool
	Priority  int
	Width     int
	Height    int
}

// builds the update-display-layout producer-command frame: [cmdType=0, 0,
// sequence, nil, [bin(layout)…], nil]
func EncodeLayout(sequence int, entries []LayoutEntry) ([]byte, error) {
	if len(entries) == 0 {
		return nil, ErrLayoutNoStream
	}
	if len(entries) > math.MaxUint16 {
		return nil, fmt.Errorf("%w: %d entries", ErrLayoutTooMany, len(entries))
	}
	out := appendMPInt(nil, 0)
	out = appendMPInt(out, 0)
	out = appendMPInt(out, sequence)
	out = append(out, 0xC0)
	if len(entries) < 16 {
		out = append(out, 0x90|byte(len(entries)))
	} else {
		out = append(out, 0xDC, byte(len(entries)>>8), byte(len(entries)))
	}
	for _, e := range entries {
		blob := make([]byte, 0, 32)
		switch {
		case e.ByCompact:
			blob = appendMPInt(blob, int(e.Compact))
		case e.Key != "":
			if len(e.Key) >= 32 {
				return nil, fmt.Errorf("%w: %d bytes", ErrLayoutKeyLong, len(e.Key))
			}
			blob = append(blob, 0xA0|byte(len(e.Key)))
			blob = append(blob, e.Key...)
		default:
			return nil, ErrLayoutNoStream
		}
		blob = appendTile(blob, e)
		if len(blob) >= 256 {
			return nil, ErrLayoutKeyLong
		}
		out = append(out, 0xC4, byte(len(blob)))
		out = append(out, blob...)
	}
	return append(out, 0xC0), nil
}

// writes what is asked of the stream named before it
func appendTile(blob []byte, e LayoutEntry) []byte {
	if e.Stop {
		return append(blob, 0x01)
	}
	blob = append(blob, 0x00)
	blob = appendMPInt(blob, e.Priority)
	if e.Width > 0 && e.Height > 0 {
		blob = appendMPInt(blob, e.Width)
		blob = appendMPInt(blob, e.Height)
	} else {
		blob = append(blob, 0xC0, 0xC0)
	}
	return append(blob, 0x00) // fit=cv
}

// writes a small non-negative int in the wire's compact form
func appendMPInt(dst []byte, value int) []byte {
	switch {
	case value >= 0 && value < 128:
		return append(dst, byte(value))
	case value >= math.MinInt16 && value <= math.MaxInt16:
		var buf [2]byte
		binary.BigEndian.PutUint16(buf[:], uint16(int16(value)))
		return append(append(dst, 0xD1), buf[:]...)
	default:
		var buf [4]byte
		binary.BigEndian.PutUint32(buf[:], uint32(value))
		return append(append(dst, 0xD2), buf[:]...)
	}
}

// returns the registry keys in a stable order so repeated layout commands
// encode identically
func (r Registry) sortedStreams() []string {
	keys := make([]string, 0, len(r))
	for key := range r {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

func cameraKey(participant string) string { return "u" + participant + ":sCAMERA" }

// the whole subscription: every registry stream by its compact id, then the
// camera of every participant the registry does not name yet by its string key
func layoutEntries(r Registry, participants []string) []LayoutEntry {
	entries, _ := r.LayoutFor() // an empty registry adds nothing
	asked := make([]string, 0, len(participants))
	for _, participant := range participants {
		if _, known := r[cameraKey(participant)]; !known {
			asked = append(asked, cameraKey(participant))
		}
	}
	sort.Strings(asked)
	for _, key := range asked {
		entries = append(entries, LayoutEntry{Key: key, Priority: 1, Width: 640, Height: 360})
	}
	return entries
}

func (r Registry) LayoutFor() ([]LayoutEntry, error) {
	streams := r.sortedStreams()
	if len(streams) == 0 {
		return nil, ErrLayoutNoStream
	}
	entries := make([]LayoutEntry, 0, len(streams))
	for _, key := range streams {
		entry := LayoutEntry{Key: key, Compact: r[key], ByCompact: true, Priority: 1, Width: 640, Height: 360}
		entries = append(entries, entry)
	}
	return entries, nil
}
