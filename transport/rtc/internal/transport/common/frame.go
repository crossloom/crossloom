package common

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
)

// wire format of the ack-based video transports (seichannel, videochannel)
const (
	// the shared magic ("OLVC")
	FrameMagic uint32 = 0x4f4c5643
	// the current wire version
	FrameVersion byte = 5

	// carries one fragment of a message
	FrameTypeData byte = 1
	// acknowledges one fragment
	FrameTypeAck byte = 2
	// announces presence; it carries no message payload
	FrameTypeHello byte = 3
	// carries one fragment of a message on an ordered stream
	FrameTypeStream byte = 4

	// matches any receiver role
	RoleAny byte = 0
	// marks a frame sent by the server side
	RoleServer byte = 1
	// marks a frame sent by the client side
	RoleClient byte = 2

	// the hello bit a receiver sets to say it delivers FrameTypeStream
	// fragments in the sender's order
	FeatureOrdered byte = 1 << 0
)

// frame header offsets
const (
	frameRoleOff        = 6
	frameBindingOff     = 7
	frameSeqOff         = 11
	frameCRCOff         = 15
	frameHelloLen       = frameSeqOff
	frameAckFragOff     = 19
	frameAckLen         = 21
	frameTotalLenOff    = 19
	frameFragIdxOff     = 23
	frameFragTotOff     = 25
	frameFragCRCOff     = 27
	frameDataHdrLen     = 31
	frameStreamIDOff    = 31
	frameStreamFloorOff = 35
	frameStreamHdrLen   = 39
	frameHelloFeatOff   = 11
	frameHelloFeatLen   = 12
)

var (
	ErrFrameTooShort       = errors.New("frame too short")
	ErrUnexpectedMagic     = errors.New("unexpected frame magic")
	ErrUnexpectedVersion   = errors.New("unexpected frame version")
	ErrAckTooShort         = errors.New("ack frame too short")
	ErrDataTooShort        = errors.New("data frame too short")
	ErrHelloTooShort       = errors.New("hello frame too short")
	ErrStreamTooShort      = errors.New("stream frame too short")
	ErrUnexpectedFrameType = errors.New("unexpected frame type")
)

// returns the role this side stamps into its frames
func LocalRole(deviceID string) byte {
	if deviceID == "" {
		return RoleServer
	}
	return RoleClient
}

// returns the role this side expects to receive frames from
func RemoteRole(deviceID string) byte {
	if deviceID == "" {
		return RoleClient
	}
	return RoleServer
}

type Frame struct {
	Type      byte
	Role      byte
	Binding   uint32
	Seq       uint32
	CRC       uint32
	TotalLen  uint32
	FragIdx   uint16
	FragTotal uint16
	// the crc32 of Payload alone, checked before the fragment is stored or
	// acknowledged
	FragCRC uint32
	// and Floor are a stream fragment's own fields
	Stream uint32
	Floor  uint32
	// what a hello announces about its sender, see FeatureOrdered
	Features byte
	Payload  []byte
}

// reports whether a receiver expecting remoteRole and holding binding should
// process this frame
func (f Frame) AcceptedBy(remoteRole byte, binding uint32) bool {
	roleOK := f.Role == RoleAny || f.Role == remoteRole
	bindingOK := f.Binding == 0 || f.Binding == binding
	return roleOK && bindingOK
}

// writes the fixed prefix shared by every frame type
func putFrameHeader(out []byte, typ, role byte, binding uint32) {
	binary.BigEndian.PutUint32(out[0:4], FrameMagic)
	out[4] = FrameVersion
	out[5] = typ
	out[frameRoleOff] = role
	binary.BigEndian.PutUint32(out[frameBindingOff:frameSeqOff], binding)
}

func EncodeData(
	role byte,
	binding, seq, crc uint32,
	totalLen, fragIdx, fragTotal int,
	payload []byte,
) []byte {
	out := make([]byte, frameDataHdrLen+len(payload))
	putFrameHeader(out, FrameTypeData, role, binding)
	putDataBody(out, seq, crc, totalLen, fragIdx, fragTotal, payload)
	copy(out[frameDataHdrLen:], payload)
	return out
}

// writes the fragmentation fields both data flavours share
func putDataBody(out []byte, seq, crc uint32, totalLen, fragIdx, fragTotal int, payload []byte) {
	binary.BigEndian.PutUint32(out[frameSeqOff:frameCRCOff], seq)
	binary.BigEndian.PutUint32(out[frameCRCOff:frameTotalLenOff], crc)
	binary.BigEndian.PutUint32(out[frameTotalLenOff:frameFragIdxOff], uint32(totalLen))
	binary.BigEndian.PutUint16(out[frameFragIdxOff:frameFragTotOff], uint16(fragIdx))
	binary.BigEndian.PutUint16(out[frameFragTotOff:frameFragCRCOff], uint16(fragTotal))
	binary.BigEndian.PutUint32(out[frameFragCRCOff:frameDataHdrLen], crc32.ChecksumIEEE(payload))
}

func EncodeAck(role byte, binding, seq, crc uint32, fragIdx uint16) []byte {
	out := make([]byte, frameAckLen)
	putFrameHeader(out, FrameTypeAck, role, binding)
	binary.BigEndian.PutUint32(out[frameSeqOff:frameCRCOff], seq)
	binary.BigEndian.PutUint32(out[frameCRCOff:frameAckFragOff], crc)
	binary.BigEndian.PutUint16(out[frameAckFragOff:frameAckLen], fragIdx)
	return out
}

// serialises one fragment of a message on an ordered stream
func EncodeStreamData(
	role byte,
	binding, stream, floor, seq, crc uint32,
	totalLen, fragIdx, fragTotal int,
	payload []byte,
) []byte {
	out := make([]byte, frameStreamHdrLen+len(payload))
	putFrameHeader(out, FrameTypeStream, role, binding)
	putDataBody(out, seq, crc, totalLen, fragIdx, fragTotal, payload)
	binary.BigEndian.PutUint32(out[frameStreamIDOff:frameStreamFloorOff], stream)
	binary.BigEndian.PutUint32(out[frameStreamFloorOff:frameStreamHdrLen], floor)
	copy(out[frameStreamHdrLen:], payload)
	return out
}

// serialises the presence beacon transports emit while idle
func EncodeHello(role byte, binding uint32) []byte {
	out := make([]byte, frameHelloLen)
	putFrameHeader(out, FrameTypeHello, role, binding)
	return out
}

func EncodeHelloFeatures(role byte, binding uint32, features byte) []byte {
	out := make([]byte, frameHelloFeatLen)
	putFrameHeader(out, FrameTypeHello, role, binding)
	out[frameHelloFeatOff] = features
	return out
}

func DecodeFrame(data []byte) (Frame, error) {
	if err := validateFrameHeader(data); err != nil {
		return Frame{}, err
	}

	frame := Frame{Type: data[5]}
	if len(data) < frameHelloLen {
		return Frame{}, shortFrameError(frame.Type)
	}
	frame.Role = data[frameRoleOff]
	frame.Binding = binary.BigEndian.Uint32(data[frameBindingOff:frameSeqOff])

	switch frame.Type {
	case FrameTypeHello:
		if len(data) >= frameHelloFeatLen {
			frame.Features = data[frameHelloFeatOff]
		}
		return frame, nil
	case FrameTypeAck:
		return decodeAckBody(frame, data)
	case FrameTypeData:
		return decodeDataBody(frame, data)
	case FrameTypeStream:
		return decodeStreamBody(frame, data)
	default:
		return Frame{}, ErrUnexpectedFrameType
	}
}

func validateFrameHeader(data []byte) error {
	if len(data) < 6 {
		return ErrFrameTooShort
	}
	if binary.BigEndian.Uint32(data[0:4]) != FrameMagic {
		return ErrUnexpectedMagic
	}
	if data[4] != FrameVersion {
		return ErrUnexpectedVersion
	}
	return nil
}

func shortFrameError(typ byte) error {
	switch typ {
	case FrameTypeAck:
		return ErrAckTooShort
	case FrameTypeData:
		return ErrDataTooShort
	case FrameTypeStream:
		return ErrStreamTooShort
	case FrameTypeHello:
		return ErrHelloTooShort
	default:
		return ErrUnexpectedFrameType
	}
}

func decodeAckBody(frame Frame, data []byte) (Frame, error) {
	if len(data) < frameAckLen {
		return Frame{}, ErrAckTooShort
	}
	frame.Seq = binary.BigEndian.Uint32(data[frameSeqOff:frameCRCOff])
	frame.CRC = binary.BigEndian.Uint32(data[frameCRCOff:frameAckFragOff])
	frame.FragIdx = binary.BigEndian.Uint16(data[frameAckFragOff:frameAckLen])
	return frame, nil
}

func decodeDataBody(frame Frame, data []byte) (Frame, error) {
	if len(data) < frameDataHdrLen {
		return Frame{}, ErrDataTooShort
	}
	takeDataBody(&frame, data)
	frame.Payload = data[frameDataHdrLen:]
	return frame, nil
}

// parses a stream fragment: the data body plus the sender's stream id and floor
func decodeStreamBody(frame Frame, data []byte) (Frame, error) {
	if len(data) < frameStreamHdrLen {
		return Frame{}, ErrStreamTooShort
	}
	takeDataBody(&frame, data)
	frame.Stream = binary.BigEndian.Uint32(data[frameStreamIDOff:frameStreamFloorOff])
	frame.Floor = binary.BigEndian.Uint32(data[frameStreamFloorOff:frameStreamHdrLen])
	frame.Payload = data[frameStreamHdrLen:]
	return frame, nil
}

// reads the fragmentation fields both data flavours share
func takeDataBody(frame *Frame, data []byte) {
	frame.Seq = binary.BigEndian.Uint32(data[frameSeqOff:frameCRCOff])
	frame.CRC = binary.BigEndian.Uint32(data[frameCRCOff:frameTotalLenOff])
	frame.TotalLen = binary.BigEndian.Uint32(data[frameTotalLenOff:frameFragIdxOff])
	frame.FragIdx = binary.BigEndian.Uint16(data[frameFragIdxOff:frameFragTotOff])
	frame.FragTotal = binary.BigEndian.Uint16(data[frameFragTotOff:frameFragCRCOff])
	frame.FragCRC = binary.BigEndian.Uint32(data[frameFragCRCOff:frameDataHdrLen])
}
