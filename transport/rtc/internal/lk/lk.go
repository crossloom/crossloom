// package lk is a livekit client: one room, data packets and video tracks,
// everything subscribed to
package lk

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pion/interceptor"
	"github.com/pion/webrtc/v4"

	"github.com/crossloom/crossloom/transport/rtc/internal/lk/pb"
	"github.com/crossloom/crossloom/transport/rtc/internal/ws"
)

const (
	protocol = 17
	version  = "2.18.2"

	labelReliable = "_reliable"
	labelLossy    = "_lossy"

	// queued in the data channel, a sender waits above it
	highWater = 1 << 20

	signalWrite  = 10 * time.Second
	publishWait  = 10 * time.Second
	signalLimit  = 8 << 20
	pingDefault  = 10 * time.Second
	readDefault  = 40 * time.Second
	iceSilence   = 10 * time.Second
	iceFailure   = 5 * time.Second
	iceKeepalive = 2 * time.Second
)

var (
	ErrClosed  = errors.New("livekit: room closed")
	ErrTimeout = errors.New("livekit: not connected in time")
)

func late(ctx context.Context) error {
	if errors.Is(ctx.Err(), context.Canceled) {
		return ctx.Err()
	}
	return ErrTimeout
}

type Config struct {
	URL, Token string
	Dialer     *ws.Dialer
	Settings   func(*webrtc.SettingEngine)
	Options    []webrtc.InterceptorOption
	// of a join, and of a resume
	Timeout time.Duration

	OnData  func(from, topic string, p []byte)
	OnTrack func(*webrtc.TrackRemote, *webrtc.RTPReceiver)
	// the connection is resumed in place; when that fails, OnLost is called
	// once and the room is over
	OnResuming, OnResumed, OnLost func()
}

type Room struct {
	c    Config
	sid  string
	id   string
	sub  *peer
	pub  *peer
	done chan struct{}
	left atomic.Uint64

	subscriberPrimary bool
	pingEvery, silent time.Duration

	reliable, lossy *webrtc.DataChannel
	drained         chan struct{}
	seqMu           sync.Mutex
	seq             uint32

	mu       sync.Mutex
	conn     *ws.Conn
	token    string
	closed   bool
	resuming bool
	received map[string]*webrtc.DataChannel
	tracks   map[string]*published
}

type published struct {
	sender *webrtc.RTPSender
	info   []byte // TrackPublishedResponse
	ready  chan struct{}
}

func Join(ctx context.Context, c Config) (*Room, error) {
	r := &Room{
		c: c, token: c.Token, done: make(chan struct{}), drained: make(chan struct{}, 1), seq: 1,
		received: make(map[string]*webrtc.DataChannel), tracks: make(map[string]*published),
	}
	ctx, cancel := context.WithTimeout(ctx, c.Timeout)
	defer cancel()
	conn, first, err := r.dial(ctx, "")
	if err != nil {
		return nil, err
	}
	var j join
	switch first.kind {
	case respJoin:
		err = j.unmarshal(first.body)
	case respLeave:
		var l leave
		_ = l.unmarshal(first.body)
		err = fmt.Errorf("livekit: refused, %s", reasonName(l.reason))
	default:
		err = fmt.Errorf("livekit: message %d instead of join", first.kind)
	}
	if err == nil {
		err = r.start(j)
	}
	if err != nil {
		conn.Close()
		return nil, err
	}
	r.conn = conn
	go r.readLoop(conn)
	go r.ping(conn)
	if !j.subscriberPrimary || j.fastPublish {
		r.pub.offer(false)
	}
	if err := r.connected(ctx); err != nil {
		r.Close()
		return nil, err
	}
	return r, nil
}

func (r *Room) start(j join) error {
	r.sid, r.id = j.sid, j.identity
	r.subscriberPrimary = j.subscriberPrimary
	r.pingEvery, r.silent = pingDefault, readDefault
	if j.pingInterval > 0 {
		r.pingEvery = time.Duration(j.pingInterval) * time.Second
	}
	if j.pingTimeout > 0 {
		r.silent = r.pingEvery + time.Duration(j.pingTimeout)*time.Second
	}
	var err error
	if r.pub, err = r.newPeer(publisher, j.configuration()); err != nil {
		return err
	}
	if r.sub, err = r.newPeer(subscriber, j.configuration()); err != nil {
		r.pub.pc.Close()
		return err
	}
	r.sub.pc.OnTrack(func(t *webrtc.TrackRemote, rc *webrtc.RTPReceiver) {
		if r.c.OnTrack != nil {
			r.c.OnTrack(t, rc)
		}
	})
	r.sub.pc.OnDataChannel(func(dc *webrtc.DataChannel) {
		r.mu.Lock()
		r.received[dc.Label()] = dc
		r.mu.Unlock()
		dc.OnMessage(r.onPacket)
	})

	ordered, unordered, once := true, false, uint16(1)
	r.lossy, err = r.pub.pc.CreateDataChannel(labelLossy,
		&webrtc.DataChannelInit{Ordered: &unordered, MaxRetransmits: &once})
	if err == nil {
		r.reliable, err = r.pub.pc.CreateDataChannel(labelReliable, &webrtc.DataChannelInit{Ordered: &ordered})
	}
	if err != nil {
		r.closePeers()
		return err
	}
	r.lossy.OnMessage(r.onPacket)
	r.reliable.OnMessage(r.onPacket)
	r.reliable.SetBufferedAmountLowThreshold(highWater / 2)
	r.reliable.OnBufferedAmountLow(func() {
		select {
		case r.drained <- struct{}{}:
		default:
		}
	})
	return nil
}

func (r *Room) newPeer(to target, conf webrtc.Configuration) (*peer, error) {
	m := &webrtc.MediaEngine{}
	if err := m.RegisterDefaultCodecs(); err != nil {
		return nil, err
	}
	i := &interceptor.Registry{}
	if err := webrtc.RegisterDefaultInterceptorsWithOptions(m, i, r.c.Options...); err != nil {
		return nil, err
	}
	s := webrtc.SettingEngine{}
	s.SetICETimeouts(iceSilence, iceFailure, iceKeepalive)
	if r.c.Settings != nil {
		r.c.Settings(&s)
	}
	pc, err := webrtc.NewAPI(
		webrtc.WithMediaEngine(m), webrtc.WithInterceptorRegistry(i), webrtc.WithSettingEngine(s),
	).NewPeerConnection(conf)
	if err != nil {
		return nil, err
	}
	p := &peer{pc: pc, send: func(sd webrtc.SessionDescription) {
		kind := reqOffer
		if sd.Type == webrtc.SDPTypeAnswer {
			kind = reqAnswer
		}
		_ = r.request(kind, description(sd))
	}}
	pc.OnICECandidate(func(c *webrtc.ICECandidate) {
		if c == nil {
			return
		}
		if b, err := trickle(c.ToJSON(), to); err == nil {
			_ = r.request(reqTrickle, b)
		}
	})
	pc.OnICEGatheringStateChange(func(s webrtc.ICEGatheringState) {
		if s == webrtc.ICEGatheringStateComplete {
			go p.gathered()
		}
	})
	pc.OnICEConnectionStateChange(func(s webrtc.ICEConnectionState) {
		if s == webrtc.ICEConnectionStateFailed {
			go r.resume(nil)
		}
	})
	return p, nil
}

type message struct {
	kind int
	body []byte
}

// sid is set to come back to the same session
func (r *Room) dial(ctx context.Context, sid string) (*ws.Conn, message, error) {
	u := strings.TrimSuffix(r.c.URL, "/")
	if strings.HasPrefix(u, "http") {
		u = "ws" + strings.TrimPrefix(u, "http")
	}
	u += fmt.Sprintf("/rtc?version=%s&protocol=%d&auto_subscribe=1", version, protocol)
	if sid != "" {
		u += "&reconnect=1&sid=" + sid
	}
	u += "&sdk=go&os=" + runtime.GOOS

	r.mu.Lock()
	token := r.token
	r.mu.Unlock()
	conn, resp, err := r.c.Dialer.DialContext(ctx, u, http.Header{"Authorization": {"Bearer " + token}})
	if err != nil {
		if resp != nil {
			return nil, message{}, fmt.Errorf("livekit: signalling: status %d: %w", resp.StatusCode, err)
		}
		return nil, message{}, fmt.Errorf("livekit: signalling: %w", err)
	}
	conn.SetReadLimit(signalLimit)
	if t, ok := ctx.Deadline(); ok {
		_ = conn.SetReadDeadline(t)
	}
	stop := context.AfterFunc(ctx, func() { conn.Close() })
	m, err := read(conn)
	if !stop() {
		err = late(ctx)
	}
	if err != nil {
		conn.Close()
		return nil, message{}, fmt.Errorf("livekit: signalling: %w", err)
	}
	return conn, m, nil
}

func read(conn *ws.Conn) (message, error) {
	for {
		kind, b, err := conn.ReadMessage()
		if err != nil {
			return message{}, err
		}
		if kind != ws.BinaryMessage {
			continue
		}
		var m message
		err = pb.Each(b, func(field int, _ uint64, v []byte) error {
			m = message{field, v}
			return nil
		})
		return m, err
	}
}

func (r *Room) readLoop(conn *ws.Conn) {
	defer conn.Close()
	for {
		_ = conn.SetReadDeadline(time.Now().Add(r.silent))
		m, err := read(conn)
		if err != nil {
			r.resume(conn)
			return
		}
		r.handle(conn, m)
	}
}

func (r *Room) handle(conn *ws.Conn, m message) {
	switch m.kind {
	case respAnswer, respOffer:
		sd, err := readDescription(m.body)
		if err != nil {
			return
		}
		if m.kind == respAnswer {
			r.pub.remote(sd)
		} else {
			r.sub.remote(sd)
		}
	case respTrickle:
		c, to, err := readTrickle(m.body)
		if err != nil {
			return
		}
		if to == publisher {
			r.pub.candidate(c)
		} else {
			r.sub.candidate(c)
		}
	case respTrackPublished:
		id, err := readPublished(m.body)
		if err != nil {
			return
		}
		r.mu.Lock()
		if t := r.tracks[id]; t != nil && t.info == nil {
			t.info = m.body
			close(t.ready)
		}
		r.mu.Unlock()
	case respToken:
		r.mu.Lock()
		r.token = string(m.body)
		r.mu.Unlock()
	case respLeave:
		var l leave
		_ = l.unmarshal(m.body)
		r.left.Store(l.reason)
		if l.action == leaveResume {
			go r.resume(conn)
			return
		}
		go r.lost()
	}
}

func (r *Room) request(kind int, body []byte) error {
	return r.write(pb.Message(nil, kind, body))
}

func (r *Room) write(b []byte) error {
	r.mu.Lock()
	conn := r.conn
	r.mu.Unlock()
	if conn == nil {
		return ErrClosed
	}
	return conn.WriteControl(ws.BinaryMessage, b, time.Now().Add(signalWrite))
}

func (r *Room) ping(conn *ws.Conn) {
	t := time.NewTicker(r.pingEvery)
	defer t.Stop()
	for {
		select {
		case <-r.done:
			return
		case <-t.C:
		}
		r.mu.Lock()
		current := r.conn == conn
		r.mu.Unlock()
		if !current {
			return
		}
		// servers before protocol 9 know the first one only
		now := uint64(time.Now().UnixMilli())
		b := pb.Uint(nil, reqPing, now)
		if r.write(b) != nil || r.write(pb.Message(nil, reqPingReq, pb.Uint(nil, 1, now))) != nil {
			return
		}
	}
}

// what the first use of the room needs
func (r *Room) connected(ctx context.Context) error {
	p := r.pub
	if r.subscriberPrimary {
		p = r.sub
	}
	return r.wait(ctx, p.up)
}

func (r *Room) wait(ctx context.Context, ok func() bool) error {
	t := time.NewTicker(10 * time.Millisecond)
	defer t.Stop()
	for !ok() {
		select {
		case <-t.C:
		case <-ctx.Done():
			return late(ctx)
		case <-r.done:
			return ErrClosed
		}
	}
	return nil
}

// comes back to the session over a new signalling connection and restarts ice.
// conn is the one that ended; nil if it was not the signalling
func (r *Room) resume(conn *ws.Conn) {
	r.mu.Lock()
	if r.closed || r.resuming || r.sub == nil || conn != nil && r.conn != conn {
		r.mu.Unlock()
		return
	}
	old := r.conn
	r.resuming, r.conn = true, nil
	r.mu.Unlock()
	if old != nil {
		old.Close()
	}
	if r.c.OnResuming != nil {
		r.c.OnResuming()
	}
	err := r.tryResume()
	r.mu.Lock()
	r.resuming = false
	r.mu.Unlock()
	if err != nil {
		if r.left.Load() == 0 {
			r.left.Store(reasonSignalClose)
		}
		r.lost()
		return
	}
	if r.c.OnResumed != nil {
		r.c.OnResumed()
	}
}

func (r *Room) tryResume() error {
	ctx, cancel := context.WithTimeout(context.Background(), r.c.Timeout)
	defer cancel()
	go func() {
		select {
		case <-r.done:
			cancel()
		case <-ctx.Done():
		}
	}()
	conn, first, err := r.dial(ctx, r.sid)
	if err != nil {
		return err
	}
	switch first.kind {
	case respLeave, respJoin:
		conn.Close()
		return errors.New("livekit: the session is gone")
	case respReconnect:
		var j join
		if err := j.unmarshalResumed(first.body); err != nil {
			conn.Close()
			return err
		}
		if len(j.ice) > 0 {
			_ = r.pub.pc.SetConfiguration(j.configuration())
			_ = r.sub.pc.SetConfiguration(j.configuration())
		}
	}
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		conn.Close()
		return ErrClosed
	}
	r.conn = conn
	r.mu.Unlock()
	if first.kind != respReconnect {
		r.handle(conn, first)
	}
	_ = r.request(reqSyncState, r.syncState())
	go r.readLoop(conn)
	go r.ping(conn)
	if !r.subscriberPrimary || r.pub.used() {
		r.pub.offer(true)
	}
	// ice that has not noticed anything is up already
	return r.connected(ctx)
}

func (r *Room) syncState() []byte {
	var b []byte
	remote, local := r.sub.pc.RemoteDescription(), r.sub.pc.LocalDescription()
	if remote == nil || local == nil {
		return b
	}
	b = pb.Message(b, 1, description(*local))
	b = pb.Message(b, 2, []byte(nil)) // everything is subscribed to
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, t := range r.tracks {
		if t.info != nil {
			b = pb.Message(b, 3, t.info)
		}
	}
	channel := func(dc *webrtc.DataChannel, to target) {
		if dc != nil && dc.ID() != nil {
			m := pb.Bytes(nil, 1, dc.Label())
			m = pb.Uint(m, 2, uint64(*dc.ID()))
			b = pb.Message(b, 4, pb.Uint(m, 3, uint64(to)))
		}
	}
	channel(r.reliable, publisher)
	channel(r.lossy, publisher)
	for _, dc := range r.received {
		channel(dc, subscriber)
	}
	return pb.Message(b, 5, description(*remote))
}

func (r *Room) Close() {
	if !r.end() {
		return
	}
	r.left.CompareAndSwap(0, reasonClient)
	b := pb.Uint(nil, 2, reasonClient)
	_ = r.request(reqLeave, b)
	r.shut()
}

func (r *Room) lost() {
	if !r.end() {
		return
	}
	r.shut()
	if r.c.OnLost != nil {
		r.c.OnLost()
	}
}

func (r *Room) end() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return false
	}
	r.closed = true
	close(r.done)
	return true
}

func (r *Room) shut() {
	r.mu.Lock()
	conn := r.conn
	r.conn = nil
	r.mu.Unlock()
	if conn != nil {
		_ = conn.WriteControl(ws.CloseMessage, ws.FormatCloseMessage(ws.CloseNormalClosure, ""),
			time.Now().Add(time.Second))
		conn.Close()
	}
	r.closePeers()
}

func (r *Room) closePeers() {
	r.pub.pc.Close()
	r.sub.pc.Close()
}

// why the room ended, by the server's words
func (r *Room) Reason() string { return reasonName(r.left.Load()) }

func (r *Room) Done() <-chan struct{} { return r.done }

func (r *Room) Connected() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return !r.closed && !r.resuming
}

func (r *Room) PublisherReady() bool {
	return r.pub.up() && r.lossy.ReadyState() == webrtc.DataChannelStateOpen &&
		r.reliable.ReadyState() == webrtc.DataChannelStateOpen
}

// waits while the channel is full. an empty to is everyone
func (r *Room) Send(topic string, p []byte, reliable bool, to string) error {
	if !r.PublisherReady() {
		ctx, cancel := context.WithTimeout(context.Background(), r.c.Timeout)
		defer cancel()
		if !r.pub.used() {
			r.pub.offer(false)
		}
		if err := r.wait(ctx, r.PublisherReady); err != nil {
			return err
		}
	}
	m := Packet{Lossy: !reliable, User: &User{Payload: p, Topic: topic}}
	if to != "" {
		m.To = []string{to}
		m.User.To = m.To
	}
	if !reliable {
		return r.lossy.Send(m.Marshal())
	}
	r.seqMu.Lock()
	defer r.seqMu.Unlock()
	for r.reliable.BufferedAmount() > highWater {
		select {
		case <-r.drained:
		case <-r.done:
			return ErrClosed
		case <-time.After(time.Second): // looks again
		}
	}
	m.Sequence = r.seq
	r.seq++
	return r.reliable.Send(m.Marshal())
}

func (r *Room) onPacket(m webrtc.DataChannelMessage) {
	var p Packet
	if m.IsString || p.Unmarshal(m.Data) != nil || p.User == nil || r.c.OnData == nil {
		return
	}
	from := p.Identity
	if from == "" {
		from = p.User.Identity
	}
	r.c.OnData(from, p.User.Topic, p.User.Payload)
}

// returns when the server has taken the track
func (r *Room) Publish(track webrtc.TrackLocal, name string) error {
	sender, err := r.pub.pc.AddTrack(track)
	if err != nil {
		return err
	}
	go func() {
		b := make([]byte, 1500)
		for {
			if _, _, err := sender.Read(b); err != nil {
				return
			}
		}
	}()
	t := &published{sender: sender, ready: make(chan struct{})}
	r.mu.Lock()
	r.tracks[track.ID()] = t
	r.mu.Unlock()
	if err := r.request(reqAddTrack, videoTrack(track.ID(), name)); err != nil {
		return err
	}
	r.pub.offer(false)
	select {
	case <-t.ready:
		return nil
	case <-r.done:
		return ErrClosed
	case <-time.After(publishWait):
		return errors.New("livekit: the server did not take the track")
	}
}

func (r *Room) Unpublish() {
	r.mu.Lock()
	tracks := r.tracks
	r.tracks = make(map[string]*published)
	r.mu.Unlock()
	for _, t := range tracks {
		_ = r.pub.pc.RemoveTrack(t.sender)
	}
	if len(tracks) > 0 {
		r.pub.offer(false)
	}
}
