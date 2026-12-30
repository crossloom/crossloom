// package lkdata is the data half of an engine on a LiveKit room
package lkdata

import (
	"time"

	"github.com/crossloom/crossloom/transport/rtc/internal/lk"
	"github.com/crossloom/crossloom/transport/rtc/internal/relaywin"
)

const (
	// the data channel LiveKit uses for the reliable lane on both peer
	// connections
	LabelReliable = "_reliable"
	// the data channel of the lossy lane
	LabelLossy = "_lossy"

	// marks the lossy lane
	DatagramTopic = "olcrtc.udp"

	// the state a roster update reports for someone who has left
	StateDisconnected = "DISCONNECTED"

	// how much one publisher channel may hold before the lane it belongs to is
	// over its budget. pion's DataChannel.Send never blocks
	BufferHighWaterMark = 512 * 1024

	// how often WaitForPeer looks at the room
	peerPollInterval = 50 * time.Millisecond

	// keeps a lane that is dropping from writing one log line per packet
	lossyDropLogEvery = 100
)

// the part of a roster entry that is read. identity is what a data packet is
// addressed to and what the sender is stamped with
type Participant struct {
	SID      string `json:"sid"`
	Identity string `json:"identity"`
	State    string `json:"state"`
}

type Config struct {
	// starts every log line and error text
	Prefix string
	// paces the relay window of a plane Lanes.NewPlane makes; the zero value is
	// DefaultRelayTiming
	Timing relaywin.Timing

	ErrClosed, ErrNoChannel, ErrEnded error

	// closed when the session closes, which releases a held sender
	Closing <-chan struct{}
	// reports whether the live subscriber peer connection is up
	SubscriberConnected func() bool

	// keys a member by its sid instead of its identity
	BySID bool
	// the peer id the upper layer sees for a key
	PeerName func(key string) string
	// called once with each key that departs, OnArrive with each that enters
	// the roster
	OnDepart, OnArrive func(key string)

	OnData, OnDatagram         func([]byte)
	OnPeerData, OnPeerDatagram func(peerID string, data []byte)
}

func DataPacket(payload []byte, topic string, dest []string, reliable bool) *lk.Packet {
	return &lk.Packet{Lossy: !reliable, To: dest, User: &lk.User{Payload: payload, Topic: topic, To: dest}}
}

// who sent the packet, and whether that is an identity and not a sid. livekit
// 1.5.3 stamps the user packet, later versions the one around it
func SenderIdentity(p *lk.Packet) (string, bool) {
	if p.User != nil && p.User.Identity != "" {
		return p.User.Identity, true
	}
	if p.User != nil && p.User.SID != "" {
		return p.User.SID, false
	}
	return p.Identity, p.Identity != ""
}
