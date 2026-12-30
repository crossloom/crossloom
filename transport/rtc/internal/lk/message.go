package lk

import (
	"encoding/json"

	"github.com/pion/webrtc/v4"

	"github.com/crossloom/crossloom/transport/rtc/internal/lk/pb"
)

// numbers are those of livekit_rtc.proto and livekit_models.proto

type Packet struct {
	Lossy    bool
	User     *User // nil for all kinds but this one
	Identity string
	SID      string
	To       []string // identities
	Sequence uint32
}

// a packet of an application. the sender and the receivers are in both structs,
// old servers know them here
type User struct {
	SID      string
	Identity string
	Payload  []byte
	Topic    string
	To       []string
}

func (p *Packet) Marshal() []byte {
	var b []byte
	b = pb.Bool(b, 1, p.Lossy)
	b = pb.Bytes(b, 4, p.Identity)
	b = pb.Strings(b, 5, p.To)
	b = pb.Uint(b, 16, uint64(p.Sequence))
	b = pb.Bytes(b, 17, p.SID)
	// at the end, as google's encoder puts it
	if u := p.User; u != nil {
		m := make([]byte, 0, len(u.Payload)+128)
		m = pb.Bytes(m, 1, u.SID)
		m = pb.Bytes(m, 2, u.Payload)
		m = pb.Bytes(m, 4, u.Topic)
		m = pb.Bytes(m, 5, u.Identity)
		m = pb.Strings(m, 6, u.To)
		b = pb.Message(b, 2, m)
	}
	return b
}

func (p *Packet) Unmarshal(b []byte) error {
	*p = Packet{}
	return pb.Each(b, func(field int, n uint64, v []byte) error {
		switch field {
		case 1:
			p.Lossy = n == 1
		case 2:
			p.User = &User{}
			return p.User.unmarshal(v)
		case 4:
			p.Identity = string(v)
		case 5:
			p.To = append(p.To, string(v))
		case 16:
			p.Sequence = uint32(n)
		case 17:
			p.SID = string(v)
		}
		return nil
	})
}

func (u *User) unmarshal(b []byte) error {
	return pb.Each(b, func(field int, _ uint64, v []byte) error {
		switch field {
		case 1:
			u.SID = string(v)
		case 2:
			u.Payload = v
		case 4:
			u.Topic = string(v)
		case 5:
			u.Identity = string(v)
		case 6:
			u.To = append(u.To, string(v))
		}
		return nil
	})
}

// SignalRequest
const (
	reqOffer     = 1
	reqAnswer    = 2
	reqTrickle   = 3
	reqAddTrack  = 4
	reqLeave     = 8
	reqSyncState = 12
	reqPing      = 14
	reqPingReq   = 16
)

// SignalResponse
const (
	respJoin           = 1
	respAnswer         = 2
	respOffer          = 3
	respTrickle        = 4
	respTrackPublished = 6
	respLeave          = 8
	respToken          = 16
	respReconnect      = 19
)

type target uint64

const (
	publisher  target = 0
	subscriber target = 1
)

type join struct {
	sid, identity     string
	ice               []webrtc.ICEServer
	subscriberPrimary bool
	fastPublish       bool
	pingTimeout       uint64 // seconds
	pingInterval      uint64
	relayOnly         bool
}

func (j *join) unmarshal(b []byte) error {
	return pb.Each(b, func(field int, n uint64, v []byte) error {
		switch field {
		case 2:
			return pb.Each(v, func(field int, _ uint64, v []byte) error {
				switch field {
				case 1:
					j.sid = string(v)
				case 2:
					j.identity = string(v)
				}
				return nil
			})
		case 5:
			return iceServer(&j.ice, v)
		case 6:
			j.subscriberPrimary = n != 0
		case 8:
			return relayOnly(&j.relayOnly, v)
		case 10:
			j.pingTimeout = n
		case 11:
			j.pingInterval = n
		case 15:
			j.fastPublish = n != 0
		}
		return nil
	})
}

// the ReconnectResponse has less
func (j *join) unmarshalResumed(b []byte) error {
	return pb.Each(b, func(field int, _ uint64, v []byte) error {
		switch field {
		case 1:
			return iceServer(&j.ice, v)
		case 2:
			return relayOnly(&j.relayOnly, v)
		}
		return nil
	})
}

func iceServer(list *[]webrtc.ICEServer, b []byte) error {
	var s webrtc.ICEServer
	err := pb.Each(b, func(field int, _ uint64, v []byte) error {
		switch field {
		case 1:
			s.URLs = append(s.URLs, string(v))
		case 2:
			s.Username = string(v)
		case 3:
			s.Credential = string(v)
		}
		return nil
	})
	*list = append(*list, s)
	return err
}

func relayOnly(to *bool, clientConfiguration []byte) error {
	return pb.Each(clientConfiguration, func(field int, n uint64, _ []byte) error {
		if field == 5 {
			*to = n == 2
		}
		return nil
	})
}

func (j *join) configuration() webrtc.Configuration {
	c := webrtc.Configuration{ICEServers: j.ice}
	if j.relayOnly {
		c.ICETransportPolicy = webrtc.ICETransportPolicyRelay
	}
	return c
}

func description(sd webrtc.SessionDescription) []byte {
	return pb.Bytes(pb.Bytes(nil, 1, sd.Type.String()), 2, sd.SDP)
}

func readDescription(b []byte) (webrtc.SessionDescription, error) {
	var sd webrtc.SessionDescription
	err := pb.Each(b, func(field int, _ uint64, v []byte) error {
		switch field {
		case 1:
			sd.Type = webrtc.NewSDPType(string(v))
		case 2:
			sd.SDP = string(v)
		}
		return nil
	})
	return sd, err
}

func trickle(c webrtc.ICECandidateInit, to target) ([]byte, error) {
	j, err := json.Marshal(c)
	if err != nil {
		return nil, err
	}
	return pb.Uint(pb.Bytes(nil, 1, j), 2, uint64(to)), nil
}

func readTrickle(b []byte) (c webrtc.ICECandidateInit, to target, err error) {
	err = pb.Each(b, func(field int, n uint64, v []byte) error {
		switch field {
		case 1:
			return json.Unmarshal(v, &c)
		case 2:
			to = target(n)
		}
		return nil
	})
	return c, to, err
}

const (
	leaveResume = 1
)

type leave struct{ reason, action uint64 }

func (l *leave) unmarshal(b []byte) error {
	return pb.Each(b, func(field int, n uint64, _ []byte) error {
		switch field {
		case 2:
			l.reason = n
		case 3:
			l.action = n
		}
		return nil
	})
}

var leaveReasons = []string{
	"UNKNOWN_REASON", "CLIENT_INITIATED", "DUPLICATE_IDENTITY", "SERVER_SHUTDOWN", "PARTICIPANT_REMOVED",
	"ROOM_DELETED", "STATE_MISMATCH", "JOIN_FAILURE", "MIGRATION", "SIGNAL_CLOSE", "ROOM_CLOSED",
	"USER_UNAVAILABLE", "USER_REJECTED", "SIP_TRUNK_FAILURE", "CONNECTION_TIMEOUT", "MEDIA_FAILURE", "AGENT_ERROR",
}

const (
	reasonClient      = 1
	reasonSignalClose = 9
)

func reasonName(r uint64) string {
	if r < uint64(len(leaveReasons)) {
		return leaveReasons[r]
	}
	return leaveReasons[0]
}

func videoTrack(id, name string) []byte {
	const (
		typeVideo    = 1
		sourceCamera = 1
		qualityHigh  = 2
	)
	b := pb.Bytes(nil, 1, id)
	b = pb.Bytes(b, 2, name)
	b = pb.Uint(b, 3, typeVideo)
	b = pb.Uint(b, 8, sourceCamera)
	return pb.Message(b, 9, pb.Uint(nil, 1, qualityHigh))
}

// TrackPublishedResponse; the track is kept as it came, for SyncState
func readPublished(b []byte) (id string, err error) {
	err = pb.Each(b, func(field int, _ uint64, v []byte) error {
		if field == 1 {
			id = string(v)
		}
		return nil
	})
	return id, err
}
