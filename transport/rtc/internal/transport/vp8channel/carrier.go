package vp8channel

import (
	"bytes"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"strings"

	"github.com/pion/rtp"
	"github.com/pion/rtp/codecs"
	"github.com/pion/webrtc/v4"
)

// a carrier is the video codec the transport's frames ride as

var ErrCarrierCodec = errors.New("vp8channel: no carrier for the engine's video codec")

// turns the RTP packets of one track into frames in the transport's own layout
type frameAssembler interface {
	processRTPPacket(pkt *rtp.Packet) []byte
	edges(pkt *rtp.Packet) frameEdges
}

type frameEdges struct{ opens, ends, alone, owed bool }

// takes a frame's first share, in the transport's layout
func (e *frameEdges) open(share []byte) {
	own, owed := readFirst(share)
	e.opens, e.alone, e.owed = true, own != nil, owed
}

type carrier struct {
	// what the published track announces
	capability webrtc.RTPCodecCapability
	// passed to the track: the packetizer, which knows where a frame can be cut
	// (alone.go)
	trackOptions []func(*webrtc.TrackLocalStaticRTP)
	// re-heads a frame for the track, into dst when it has the room
	dress func(dst, frame []byte, keyframe bool) []byte
	// makes the reader of one remote track
	newAssembler func() frameAssembler
	// lists the MIME types of the remote tracks that are read; the rest are
	// drained
	reads []string
	// says the relay asks for keyframes (RTCP PLI) and forwards nothing of a
	// track until one arrives
	keyframes bool
}

// the carrier for the codec an engine names; none named is VP8
func carrierFor(mime string) (*carrier, error) {
	switch {
	case mime == "", strings.EqualFold(mime, webrtc.MimeTypeVP8):
		return &carrier{
			capability: webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypeVP8, ClockRate: 90000},
			trackOptions: []func(*webrtc.TrackLocalStaticRTP){
				webrtc.WithPayloader(func(webrtc.RTPCodecCapability) (rtp.Payloader, error) {
					return &vp8Payloader{}, nil
				}),
			},
			newAssembler: func() frameAssembler { return &vp8FrameState{} },
			reads:        []string{webrtc.MimeTypeVP8, mimeTypeRED},
		}, nil
	case strings.EqualFold(mime, webrtc.MimeTypeVP9):
		return &carrier{
			capability: webrtc.RTPCodecCapability{
				MimeType: webrtc.MimeTypeVP9, ClockRate: 90000, SDPFmtpLine: "profile-id=0",
			},
			trackOptions: []func(*webrtc.TrackLocalStaticRTP){
				webrtc.WithPayloader(func(webrtc.RTPCodecCapability) (rtp.Payloader, error) {
					return newVP9Payloader(), nil
				}),
			},
			dress:        vp9Dress,
			newAssembler: func() frameAssembler { return &vp9FrameState{} },
			reads:        []string{webrtc.MimeTypeVP9},
			keyframes:    true,
		}, nil
	default:
		return nil, fmt.Errorf("%w: %q", ErrCarrierCodec, mime)
	}
}

// says whether a remote track of this MIME type carries frames
func (c *carrier) accepts(mime string) bool {
	if c == nil {
		return strings.EqualFold(mime, webrtc.MimeTypeVP8) || strings.EqualFold(mime, mimeTypeRED)
	}
	for _, m := range c.reads {
		if strings.EqualFold(mime, m) {
			return true
		}
	}
	return false
}

// marks all but the real keyframes as interframes, by the low bit of a vp8 frame.
// telemost drops most of a track that is all keyframes, vk teams is slower with
// interframes
func vp8Dress(dst, frame []byte, keyframe bool) []byte {
	dst = append(dst[:0], frame...)
	if !keyframe && len(dst) > 0 {
		dst[0] |= 1
	}
	return dst
}

func (c *carrier) assembler() frameAssembler {
	if c == nil {
		return &vp8FrameState{}
	}
	return c.newAssembler()
}

// a real libvpx keyframe of a black 320x180 picture, what a browser encodes for
// one (WebCodecs, vp09.00.10.08)
var vp9Head = []byte{
	0x82, 0x49, 0x83, 0x42, 0x60, 0x13, 0xf0, 0x0b, 0x36, 0x66, 0x38, 0x24, 0x1c, 0x19, 0x92, 0x00,
	0x00, 0x50, 0x43, 0xe8, 0xbf, 0x40, 0x00, 0x67, 0x3f, 0xfe, 0x2f, 0x20, 0x00, 0x04, 0xee, 0x66,
	0xa7, 0x89, 0xd3, 0xfb, 0x17, 0xd3, 0x70, 0x4c, 0xc4, 0xe7, 0xd9, 0x1b, 0x5b, 0xe5, 0xac, 0x4c,
	0x31, 0x1d, 0x90, 0x67, 0xac, 0xb3, 0x74, 0x35, 0x3e, 0x92, 0xab, 0xc1, 0xec, 0x2d, 0xe8, 0x00,
	0x85, 0x59, 0x2c, 0xf0,
}

const (
	// and vp9HeadHeight are the picture vp9Head encodes
	vp9HeadWidth  = 320
	vp9HeadHeight = 180
	// the two bytes that end a VP9 sample: how many bytes of it, counted from
	// the start, are the carrier's own
	vp9TrailerLen = 2
	// how long a sample that has to count as a keyframe is made
	vp9KeyframeSpan = 1400
	// the payload descriptor of every packet (flags and a 15-bit picture id),
	// vp9StructureLen the scalability structure the first packet of a keyframe
	// adds (one layer and its size)
	vp9DescriptorLen = 3
	vp9StructureLen  = 5
)

// what a keyframe is padded with
var vp9Padding [vp9KeyframeSpan]byte

// re-heads a frame of the transport's own layout for a VP9 track
func vp9Dress(dst, frame []byte, keyframe bool) []byte {
	body := frame[min(len(vp8Keepalive), len(frame)):]
	pad := 0
	if keyframe {
		pad = max(vp9KeyframeSpan-len(vp9Head)-len(body)-vp9TrailerLen, 0)
	}
	out := dst[:0]
	out = append(out, vp9Head...)
	out = append(out, vp9Padding[:pad]...)
	out = append(out, body...)
	return binary.BigEndian.AppendUint16(out, uint16(len(vp9Head)+pad))
}

// says where the batch of a dressed sample starts and ends; both at its end for
// a sample without one
func vp9Batch(sample []byte) (int, int) {
	end := len(sample) - vp9TrailerLen
	if end < 0 {
		return len(sample), len(sample)
	}
	return min(int(binary.BigEndian.Uint16(sample[end:]))+addressLen, end), end
}

// the transport's own view of a frame's first share, which ends before the
// trailer that says where the epoch header is
func vp9First(share []byte) []byte {
	for _, magic := range [][4]byte{kcpBatchMagic, datagramBatchMagic} {
		at := bytes.Index(share, magic[:])
		if at < epochHdrLen {
			continue
		}
		if _, _, _, ok := parseEpochHeader(share[at-epochHdrLen:]); ok {
			return share[at-epochHdrLen:]
		}
	}
	return nil
}

// the transport's own view of a VP9 sample
func vp9Undress(sample []byte) []byte {
	n := len(sample)
	if n < vp9TrailerLen {
		return nil
	}
	head := int(binary.BigEndian.Uint16(sample[n-vp9TrailerLen:]))
	if head < tokenOff || head+epochHdrLen-tokenOff+vp9TrailerLen > n {
		return nil
	}
	return sample[head-tokenOff : n-vp9TrailerLen]
}

// packetizes a sample the way libwebrtc does a single-layer VP9 keyframe (read
// off the SFU's forward of a browser, 2026-10-11)
type vp9Payloader struct {
	pictureID uint16
}

func newVP9Payloader() *vp9Payloader {
	var b [2]byte
	_, _ = rand.Read(b[:])
	return &vp9Payloader{pictureID: binary.BigEndian.Uint16(b[:]) & 0x7fff}
}

const (
	vp9FlagPictureID = 0x80   // I: a picture id follows
	vp9FlagFlexible  = 0x10   // f: flexible mode
	vp9FlagBegin     = 0x08   // b: first packet of the frame
	vp9FlagEnd       = 0x04   // e: last packet of the frame
	vp9FlagStructure = 0x02   // v: the scalability structure follows
	vp9FlagNotRef    = 0x01   // z: not a reference for upper spatial layers
	vp9LongPictureID = 0x8000 // m, on the picture id's two bytes: the id is 15 bits
	vp9OneLayerSized = 0x10   // N_S=0, Y=1, G=0: one layer, its width and height
)

func (p *vp9Payloader) Payload(mtu uint16, sample []byte) [][]byte {
	first, rest := int(mtu)-vp9DescriptorLen-vp9StructureLen, int(mtu)-vp9DescriptorLen
	if len(sample) == 0 || first <= 0 {
		return nil
	}
	id := p.pictureID
	p.pictureID = (p.pictureID + 1) & 0x7fff

	batch, end := vp9Batch(sample)
	ends, alone := shares(sample, batch, end, first, rest)
	packets := make([][]byte, 0, len(ends))
	start := 0
	for i, stop := range ends {
		pkt := make([]byte, vp9DescriptorLen, vp9DescriptorLen+max(vp9StructureLen, addressEntryLen)+stop-start)
		pkt[0] = vp9FlagPictureID | vp9FlagFlexible | vp9FlagNotRef
		binary.BigEndian.PutUint16(pkt[1:], vp9LongPictureID|id)
		switch {
		case i == 0:
			pkt[0] |= vp9FlagBegin | vp9FlagStructure
			pkt = append(pkt, vp9OneLayerSized)
			pkt = binary.BigEndian.AppendUint16(pkt, vp9HeadWidth)
			pkt = binary.BigEndian.AppendUint16(pkt, vp9HeadHeight)
		case alone:
			pkt = appendAddressEntry(pkt, sample[batch-addressLen:batch])
		}
		if i == len(ends)-1 {
			pkt[0] |= vp9FlagEnd
		}
		packets = append(packets, append(pkt, sample[start:stop]...))
		start = stop
	}
	return packets
}

// assembles the packets of one VP9 track into frames, with the same strictness
// as vp8FrameState
type vp9FrameState struct {
	pkt codecs.VP9Packet
	frameShares
}

// reads what processRTPPacket goes by: B opens a frame, E or the marker ends it
func (*vp9FrameState) edges(pkt *rtp.Packet) frameEdges {
	var read codecs.VP9Packet
	share, err := read.Unmarshal(pkt.Payload)
	if err != nil {
		return frameEdges{ends: pkt.Marker}
	}
	ends := read.E || pkt.Marker
	edges := frameEdges{ends: ends, alone: readsAlone(vp9InBatch(share, ends))}
	if read.B {
		edges.open(vp9First(share))
	}
	return edges
}

// a share without the sample's trailer, which the last one ends with
func vp9InBatch(share []byte, last bool) []byte {
	if last {
		return share[:max(len(share)-vp9TrailerLen, 0)]
	}
	return share
}

// returns a frame in the transport's layout when pkt completes one or can be
// read alone, nil otherwise
func (s *vp9FrameState) processRTPPacket(pkt *rtp.Packet) []byte {
	s.follow(pkt.SequenceNumber)
	share, err := s.pkt.Unmarshal(pkt.Payload)
	if err != nil {
		s.drop()
		return nil
	}
	ends := s.pkt.E || pkt.Marker
	frame, whole := s.add(share, vp9InBatch(share, ends), s.pkt.B, ends, vp9First)
	if whole {
		return vp9Undress(frame)
	}
	return frame
}
