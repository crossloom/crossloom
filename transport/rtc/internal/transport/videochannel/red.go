package videochannel

import (
	"strings"

	"github.com/pion/interceptor"
	"github.com/pion/rtp"
	"github.com/pion/webrtc/v4"

	"github.com/crossloom/crossloom/transport/rtc/internal/transport/common"
)

// the RFC 2198 wrapper WebRTC negotiates for video FEC (RFC 5109)
const mimeTypeRED = "video/red"

const (
	redFirstPackets = 64 // packets inspected for a decodable primary block
)

// reads a video/red track as the codec of its primary blocks
type redSource struct {
	src     rtpSource
	redType uint8
	primary uint8
	pending *rtp.Packet // the packet remoteSource read to learn the codec
}

func (r *redSource) ReadRTP() (*rtp.Packet, interceptor.Attributes, error) {
	for {
		pkt, attrs, err := r.next()
		if err != nil {
			return nil, nil, err
		}
		if pkt.PayloadType != r.redType {
			return pkt, attrs, nil
		}
		payloadType, data, unwrapErr := common.REDPrimary(pkt.Payload)
		if unwrapErr != nil || payloadType != r.primary {
			continue
		}
		pkt.PayloadType = payloadType
		pkt.Payload = data
		return pkt, attrs, nil
	}
}

func (r *redSource) next() (*rtp.Packet, interceptor.Attributes, error) {
	if pkt := r.pending; pkt != nil {
		r.pending = nil
		return pkt, nil, nil
	}
	pkt, attrs, err := r.src.ReadRTP()
	if err != nil {
		return nil, nil, err
	}
	return pkt, attrs, nil
}

type remoteTrack interface {
	rtpSource
	Codec() webrtc.RTPCodecParameters
	PayloadType() webrtc.PayloadType
}

// picks what a remote track is read through and decoded as
func remoteSource(track remoteTrack, codecs []webrtc.RTPCodecParameters) (rtpSource, codecSpec, bool) {
	mime := track.Codec().MimeType
	if !strings.EqualFold(mime, mimeTypeRED) {
		codec, ok := codecSpecForMime(mime)
		return track, codec, ok
	}
	for range redFirstPackets {
		pkt, _, err := track.ReadRTP()
		if err != nil {
			return nil, codecSpec{}, false
		}
		payloadType, _, unwrapErr := common.REDPrimary(pkt.Payload)
		if unwrapErr != nil {
			continue
		}
		codec, ok := codecSpecForMime(mimeByPayloadType(codecs, payloadType))
		if !ok {
			continue // FEC, or a codec the transport does not decode
		}
		source := &redSource{src: track, redType: uint8(track.PayloadType()), primary: payloadType, pending: pkt}
		return source, codec, true
	}
	return nil, codecSpec{}, false
}

// the MIME type negotiated for a payload type, or ""
func mimeByPayloadType(codecs []webrtc.RTPCodecParameters, payloadType uint8) string {
	for _, codec := range codecs {
		if uint8(codec.PayloadType) == payloadType {
			return codec.MimeType
		}
	}
	return ""
}
