package lkdata

import (
	"context"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/pion/webrtc/v4"

	"github.com/crossloom/crossloom/transport/rtc/internal/engine"
	"github.com/crossloom/crossloom/transport/rtc/internal/lk"
	"github.com/crossloom/crossloom/transport/rtc/internal/logger"
)

// the data half of a session's methods, over whichever plane is live
type Lanes struct {
	cfg     Config
	current func() *Plane
	closed  func() bool

	// the key the last handshake this session completed confirmed
	server atomic.Pointer[string]
}

// sets the lanes up: current returns the live attempt's plane or nil, closed
// reports whether the session is closed
func (l *Lanes) Init(cfg Config, current func() *Plane, closed func() bool) {
	if cfg.Timing.Window == 0 {
		cfg.Timing = DefaultRelayTiming()
	}
	l.cfg, l.current, l.closed = cfg, current, closed
}

// a plane that follows the lanes' Config: how members are keyed and who is told
// of departures and arrivals
func (l *Lanes) NewPlane() *Plane {
	p := NewPlane(l.cfg.Timing)
	p.bySID, p.onDepart, p.onArrive = l.cfg.BySID, l.cfg.OnDepart, l.cfg.OnArrive
	return p
}

func (l *Lanes) Wire(p *Plane, publisher, reliable bool, dc *webrtc.DataChannel) {
	switch {
	case publisher && reliable:
		p.pubRel.Store(dc)
		// the wake for a sender parked over the high-water mark
		dc.SetBufferedAmountLowThreshold(BufferHighWaterMark)
		dc.OnBufferedAmountLow(p.openSendWindow)
	case publisher:
		p.pubLossy.Store(dc)
	case reliable:
		p.subRel.Store(dc)
	default:
		p.subLossy.Store(dc)
	}
	if !publisher {
		dc.OnMessage(func(msg webrtc.DataChannelMessage) {
			l.HandlePacket(p, msg.Data)
		})
	}
}

// publishes one payload on the reliable lane, to the whole room
func (l *Lanes) Send(data []byte) error {
	return l.publish(data, "", nil, true)
}

// publishes one payload on the reliable lane, to a single participant
func (l *Lanes) SendTo(peerID string, data []byte) error {
	return l.publish(data, "", destinations(peerID), true)
}

// publishes one payload on the lossy lane, to the whole room
func (l *Lanes) SendDatagram(data []byte) error {
	return l.publish(data, DatagramTopic, nil, false)
}

// publishes one payload on the lossy lane, to a single participant
func (l *Lanes) SendDatagramTo(peerID string, data []byte) error {
	return l.publish(data, DatagramTopic, destinations(peerID), false)
}

func destinations(peerID string) []string {
	if peerID == "" {
		return nil
	}
	return []string{peerID}
}

// writes one data packet to the publisher channel of a lane
func (l *Lanes) publish(payload []byte, topic string, dest []string, reliable bool) error {
	if l.closed() {
		return l.cfg.ErrClosed
	}
	p := l.current()
	if p == nil || p.Done() {
		return l.cfg.ErrNoChannel
	}
	dc := p.Publisher(reliable)
	if !laneOpen(dc) {
		return l.cfg.ErrNoChannel
	}
	keys, err := l.keys(p, dest)
	if err != nil {
		return err
	}
	keys = p.roomDest(keys)
	to, ok := p.addresses(keys)
	if !ok {
		return l.cfg.ErrEnded
	}
	key := p.windowKey(keys)
	if !reliable {
		if dc.BufferedAmount() > BufferHighWaterMark || (key != "" && p.win.Over(key, DatagramSlack, time.Now())) {
			p.dropLossy(l.cfg.Prefix)
			return nil
		}
	} else if held := l.awaitLane(p, dc, key); held != nil {
		return held
	}
	frame := DataPacket(payload, topic, to, reliable).Marshal()
	if err := dc.Send(frame); err != nil {
		return fmt.Errorf("%s data channel send: %w", l.cfg.Prefix, err)
	}
	l.countRelayed(p, key, len(frame))
	return nil
}

// holds a reliable send for the lane's mark and then for its destination's
// relay window
func (l *Lanes) awaitLane(p *Plane, dc *webrtc.DataChannel, key string) error {
	epoch := p.relayEpoch(key)
	if err := l.awaitSendWindow(p, dc); err != nil {
		return err
	}
	return l.AwaitRelayWindow(p, key, epoch)
}

// maps the peer ids a payload is addressed to back to roster keys
func (l *Lanes) keys(p *Plane, dest []string) ([]string, error) {
	if l.cfg.PeerName == nil || len(dest) == 0 {
		return dest, nil
	}
	key, ok := l.key(p, dest[0])
	if !ok {
		return nil, l.cfg.ErrEnded
	}
	return []string{key}, nil
}

// the roster key the peer id stands for
func (l *Lanes) key(p *Plane, peerID string) (string, bool) {
	if l.cfg.PeerName == nil {
		return peerID, true
	}
	return p.keyOf(peerID, l.cfg.PeerName)
}

// the peer id the upper layer sees for key
func (l *Lanes) name(p *Plane, key string) string {
	if l.cfg.PeerName == nil || key == "" {
		return key
	}
	return p.nameFor(key, l.cfg.PeerName)
}

// the identities the packet to keys goes to
func (p *Plane) addresses(keys []string) ([]string, bool) {
	if !p.bySID || len(keys) == 0 {
		return keys, true
	}
	out := make([]string, 0, len(keys))
	for _, key := range keys {
		identity, ok := p.held(key)
		if !ok || identity == "" {
			return nil, false
		}
		out = append(out, identity)
	}
	return out, true
}

// holds the caller while the reliable lane is over its budget. pion's Send
// never blocks
func (l *Lanes) awaitSendWindow(p *Plane, dc *webrtc.DataChannel) error {
	for {
		window := p.sendWindow()
		if dc.BufferedAmount() <= BufferHighWaterMark {
			return nil
		}
		select {
		case <-window:
		case <-p.done:
			return l.cfg.ErrClosed
		case <-l.cfg.Closing:
			return l.cfg.ErrClosed
		}
	}
}

func (l *Lanes) HandlePacket(p *Plane, frame []byte) {
	if l.closed() || p.Done() {
		return
	}
	var packet lk.Packet
	if err := packet.Unmarshal(frame); err != nil {
		logger.Debugf("%s: data packet: %v", l.cfg.Prefix, err)
		return
	}
	user := packet.User
	if user == nil {
		// speaker updates, transcriptions, chat and the rest of what the room
		// puts on these channels
		return
	}
	sender, byIdentity := l.sender(p, &packet)
	if sender == "" && p.bySID {
		// nobody the roster can place
		return
	}
	if sender != "" && sender == p.Local() {
		// our own payload, relayed back to us
		return
	}
	switch user.Topic {
	case WindowTopic:
		l.handleWindowFrame(p, sender, byIdentity, user.Payload)
	case DatagramTopic:
		l.deliver(p, sender, user.Payload, l.cfg.OnPeerDatagram, l.cfg.OnDatagram)
	default:
		l.deliver(p, sender, user.Payload, l.cfg.OnPeerData, l.cfg.OnData)
	}
}

// the key of a packet's sender, noted in the roster, and whether the key is one
// a window may be kept under
func (l *Lanes) sender(p *Plane, packet *lk.Packet) (string, bool) {
	if p.bySID {
		return p.senderSID(packet)
	}
	sender, byIdentity := SenderIdentity(packet)
	if byIdentity && sender != p.Local() {
		// only an identity belongs in the roster
		p.NotePeer(sender)
	}
	return sender, byIdentity
}

func (p *Plane) senderSID(packet *lk.Packet) (string, bool) {
	identity, sid := packet.User.Identity, packet.User.SID
	if identity == "" {
		identity = packet.Identity
	}
	if sid == "" && identity != "" {
		sid = p.sidOf(identity)
	}
	if sid != "" && identity != "" {
		p.note(sid, identity)
	}
	return sid, sid != ""
}

func (l *Lanes) deliver(p *Plane, sender string, payload []byte, toPeer func(string, []byte), plain func([]byte)) {
	switch {
	case toPeer != nil && sender != "":
		toPeer(l.name(p, sender), payload)
	case plain != nil:
		plain(payload)
	}
}

// reports whether the reliable lane is open and under its budget
func (l *Lanes) CanSend() bool {
	return !l.closed() && laneReady(l.PublisherChannel(true))
}

// reports whether the lossy lane is open and under its budget
func (l *Lanes) DatagramCanSend() bool {
	return !l.closed() && laneReady(l.PublisherChannel(false))
}

func (l *Lanes) SubscriberCanSend() bool {
	return !l.closed() && l.cfg.SubscriberConnected != nil && l.cfg.SubscriberConnected()
}

func (l *Lanes) GetBufferedAmount() uint64 {
	var buffered uint64
	for _, dc := range []*webrtc.DataChannel{l.PublisherChannel(true), l.PublisherChannel(false)} {
		if dc != nil {
			buffered += dc.BufferedAmount()
		}
	}
	return buffered
}

// returns the live publisher channel of one lane
func (l *Lanes) PublisherChannel(reliable bool) *webrtc.DataChannel {
	p := l.current()
	if p == nil || p.Done() {
		return nil
	}
	return p.Publisher(reliable)
}

func laneOpen(dc *webrtc.DataChannel) bool {
	return dc != nil && dc.ReadyState() == webrtc.DataChannelStateOpen
}

// what a lane has to be for the layer above to write on it
func laneReady(dc *webrtc.DataChannel) bool {
	return laneOpen(dc) && dc.BufferedAmount() <= BufferHighWaterMark
}

// the peer id this session is addressed by, empty until the engine has set the
// plane's own key
func (l *Lanes) LocalPeerID() string {
	p := l.current()
	if p == nil {
		return ""
	}
	return l.name(p, p.Local())
}

// binds this session to the one remote peer the tunnel handshake authenticated
func (l *Lanes) ConfirmPeer(peerID string) error {
	if peerID == "" {
		return fmt.Errorf("%w: empty identity", engine.ErrInvalidPeerID)
	}
	p := l.current()
	if p == nil || p.Done() {
		return l.cfg.ErrClosed
	}
	key, ok := l.key(p, peerID)
	if !ok {
		return l.cfg.ErrEnded
	}
	if old := p.confirmed.Swap(&key); old != nil && *old != key {
		p.forgetRelayPeer(*old)
	}
	l.server.Store(&key)
	l.sendWindowFrame(p, key, WindowMark, 0)
	return nil
}

// drops the confirmed binding, after an upper-layer handshake failure
func (l *Lanes) ResetPeer() {
	p := l.current()
	if p == nil {
		return
	}
	if old := p.confirmed.Swap(nil); old != nil {
		p.forgetRelayPeer(*old)
	}
}

// blocks until someone else is in the room
func (l *Lanes) WaitForPeer(ctx context.Context) error {
	ticker := time.NewTicker(peerPollInterval)
	defer ticker.Stop()
	for {
		if l.HasPeer() {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("%s wait for peer: %w", l.cfg.Prefix, ctx.Err())
		case <-l.cfg.Closing:
			return l.cfg.ErrClosed
		case <-ticker.C:
		}
	}
}

// reports whether the live connection attempt knows of anyone else
func (l *Lanes) HasPeer() bool {
	p := l.current()
	if p == nil {
		return false
	}
	return p.Confirmed() != "" || p.hasRemote()
}

func (l *Lanes) PeerSeen() bool {
	server := loadString(&l.server)
	p := l.current()
	if server == "" || p == nil || p.Done() {
		return false
	}
	return p.InRoom(server)
}
