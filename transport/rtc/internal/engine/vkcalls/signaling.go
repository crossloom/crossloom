package vkcalls

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"sync"
	"time"

	"github.com/crossloom/crossloom/transport/rtc/internal/ws"

	"github.com/crossloom/crossloom/transport/rtc/internal/logger"
	"github.com/crossloom/crossloom/transport/rtc/internal/protect"
)

// signaling errors, all static for wrapping discipline
var (
	ErrSignalingEndpoint      = errors.New("vkcalls: invalid signaling endpoint")
	ErrParticipantID          = errors.New("vkcalls: invalid participant id")
	ErrSignalingClosed        = errors.New("vkcalls: signaling socket closed")
	ErrSignalingRejected      = errors.New("vkcalls: signaling command rejected")
	ErrSignalingTimeout       = errors.New("vkcalls: signaling response timeout")
	ErrSignalingNotServer     = errors.New("vkcalls: conversation is not in SERVER topology")
	ErrSignalingPayload       = errors.New("vkcalls: signaling command payload")
	ErrSignalingFrameTooLarge = errors.New("vkcalls: signaling command exceeds one frame")
)

const (
	wsHandshakeTimeout = 20 * time.Second
	commandTimeout     = 15 * time.Second
	connectionTimeout  = 30 * time.Second

	// bounds one command frame
	signalingWriteBuffer = 256 << 10

	// wire field names and values used more than once
	fieldSequence    = "sequence"
	fieldDescription = "description"
	fieldPeerID      = "peerId"
	noteConnection   = "connection"
	noteTopology     = "topology-changed"
	noteProducer     = "producer-updated"
	noteJoined       = "participant-joined"
	noteMedia        = "media-settings-changed"
	noteHungup       = "hungup"
	frameTypeError   = "error"
	reasonHungup     = "HUNGUP"
	topologyServer   = "SERVER"
)

// the wire constants that tell the okcalls signaling family which client is
// speaking
type clientProfile struct {
	clientType   string // WS query clientType
	appVersion   string // WS query appVersion
	version      string // WS query version, the join's protocolVersion
	capabilities string // WS query capabilities mask, hex upper
	// the Origin/Referer base the dial sends
	origin string
	// the endpoint query key naming this participant
	selfKey string
	// the change-media-settings payload: the flags each client may set
	mediaSettings map[string]any
	// has the session judge its own link (stall.go) and report every lost link
	// up before it rejoins
	watchesStall bool
}

var (
	vkProfile = clientProfile{
		clientType: "VK", appVersion: "1.1", version: "5",
		capabilities: "2F7F", origin: "https://vk.com", selfKey: "userId",
		mediaSettings: map[string]any{
			"isAudioEnabled": false, "isVideoEnabled": false,
			"isScreenSharingEnabled": false, "isFastScreenSharingEnabled": false,
			"isAudioSharingEnabled": false, "isAnimojiEnabled": true,
		},
	}
	vkTeamsProfile = clientProfile{
		clientType: "VK_TEAMS", appVersion: "0.0.0", version: "6",
		capabilities: "253F", origin: "https://myteam.mail.ru", selfKey: fieldPeerID,
		mediaSettings: map[string]any{
			"isAudioEnabled": false, "isVideoEnabled": false,
			"isScreenSharingEnabled": false, "isFastScreenSharingEnabled": false,
			"isAudioSharingEnabled": false,
		},
		watchesStall: true,
	}
)

type notification struct {
	Type         string `json:"type"`
	Sequence     int64  `json:"sequence"`
	Response     string `json:"response"`
	Notification string `json:"notification"`
	Stamp        int64  `json:"stamp"`
	PeerID       *struct {
		ID int64 `json:"id"`
	} `json:"peerId"`
	SessionID   string `json:"sessionId"`
	Description string `json:"description"`
	// the topology-changed notification's value; the connection notification
	// carries it inside Conversation instead
	Topology     string `json:"topology"`
	Conversation *struct {
		Topology     string `json:"topology"`
		Participants []struct {
			ID    any    `json:"id"`
			State string `json:"state"`
		} `json:"participants"`
	} `json:"conversation"`
	ParticipantID any `json:"participantId"`
}

type signalingClient struct {
	conn    *ws.Conn
	writeMu sync.Mutex
	pending sync.Map // int64 -> chan notification

	sequence int64
	stamp    int64
	self     string
	// how long readLoop waits for any frame (signalingSilence)
	silence time.Duration
	// a socket ended by its silence sends the hangup first (VK_TEAMS,
	// watchesStall)
	leaveOnSilence bool

	notifications chan notification
	// members are the comings and goings of the others that were not read yet,
	// and membersTold says that there are some
	membersMu   sync.Mutex
	members     []notification
	membersTold chan struct{}
	closed      chan struct{}
	closeOnce   sync.Once
}

// bounds the comings and goings that wait to be read
const maxMembers = 4096

// bounds one signalling frame: a signalling peer cannot make this process
// buffer more than that in one read
const wsReadLimit = 8 << 20

func dialSignaling(
	ctx context.Context, endpoint string, p clientProfile, resolver protect.Lookup,
) (*signalingClient, error) {
	return dialSignalingWithin(ctx, endpoint, p, resolver, signalingSilence)
}

// dialSignaling with the read silence given (tests shorten it)
func dialSignalingWithin(
	ctx context.Context, endpoint string, p clientProfile, resolver protect.Lookup, silence time.Duration,
) (*signalingClient, error) {
	target, err := signalingURL(endpoint, p)
	if err != nil {
		return nil, err
	}
	dialer := protect.NewWebSocketDialer(wsHandshakeTimeout, resolver)
	if parsed, parseErr := url.Parse(target); parseErr == nil {
		q := parsed.Query()
		for _, k := range []string{"token", "userId", "externalUserId", "conversationId", fieldPeerID} {
			if q.Has(k) {
				q.Set(k, "redacted")
			}
		}
		logger.Debugf("vkcalls: signaling url %s?%s", parsed.Path, q.Encode())
	}
	conn, response, err := dialer.DialContext(ctx, target, http.Header{
		"Origin":  {p.origin},
		"Referer": {p.origin + "/"},
	})
	if response != nil && response.Body != nil {
		_ = response.Body.Close()
	}
	if err != nil {
		return nil, fmt.Errorf("vkcalls: signaling dial: %w", withoutURL(err))
	}
	conn.SetReadLimit(wsReadLimit)
	client := &signalingClient{
		conn:           conn,
		self:           selfParticipant(endpoint, p),
		silence:        silence,
		notifications:  make(chan notification, 16),
		membersTold:    make(chan struct{}, 1),
		closed:         make(chan struct{}),
		leaveOnSilence: p.watchesStall,
	}
	go client.readLoop()
	return client, nil
}

// extends the join endpoint with the client parameters the SDK sends on a fresh
// join
func signalingURL(endpoint string, p clientProfile) (string, error) {
	u, err := url.Parse(endpoint)
	// ws:// is the local-test transport; production endpoints arrive from the
	// auth provider, which accepts only wss
	if err != nil || (u.Scheme != "wss" && u.Scheme != "ws") {
		return "", ErrSignalingEndpoint
	}
	q := u.Query()
	q.Set("platform", "WEB")
	q.Set("appVersion", p.appVersion)
	q.Set("version", p.version)
	q.Set("device", "browser")
	q.Set("capabilities", p.capabilities)
	q.Set("clientType", p.clientType)
	q.Set("tgt", "join")
	u.RawQuery = q.Encode()
	return u.String(), nil
}

// strips the URL a *url.Error quotes (the signalling endpoint carries the join
// token) and keeps what failed and why
func withoutURL(err error) error {
	var ue *url.Error
	if errors.As(err, &ue) {
		return fmt.Errorf("%s: %w", ue.Op, ue.Err)
	}
	return err
}

func selfParticipant(endpoint string, p clientProfile) string {
	u, err := url.Parse(endpoint)
	if err != nil {
		return ""
	}
	return u.Query().Get(p.selfKey)
}

func (c *signalingClient) Self() string { return c.self }

// exposes the server frames but the ones takeMembers returns
func (c *signalingClient) Notifications() <-chan notification { return c.notifications }

// returns who came and went since the last call, in order; membersTold says
// when there is something to take
func (c *signalingClient) takeMembers() []notification {
	c.membersMu.Lock()
	defer c.membersMu.Unlock()
	taken := c.members
	c.members = nil
	return taken
}

// keeps a notice of who came or went; false when it is no such notice, or when
// too many wait
func (c *signalingClient) keepMember(note notification) bool {
	switch note.Notification {
	case noteJoined, noteMedia, noteHungup:
	default:
		return false
	}
	c.membersMu.Lock()
	defer c.membersMu.Unlock()
	if len(c.members) >= maxMembers {
		return false
	}
	c.members = append(c.members, note)
	select {
	case c.membersTold <- struct{}{}:
	default:
	}
	return true
}

func (c *signalingClient) Closed() <-chan struct{} { return c.closed }

// how long the socket may stay quiet before it is taken for dead
const signalingSilence = 30 * time.Second

func (c *signalingClient) readLoop() {
	defer c.shutdown()
	for {
		if err := c.conn.SetReadDeadline(time.Now().Add(c.silence)); err != nil {
			return
		}
		messageType, data, err := c.conn.ReadMessage()
		if err != nil {
			c.leaveIfSilent(err)
			return
		}
		if messageType != ws.TextMessage {
			continue
		}
		if string(data) == "ping" {
			_ = c.write(ws.TextMessage, []byte("pong"))
			continue
		}
		var note notification
		if err := json.Unmarshal(data, &note); err != nil {
			// frames are never logged raw: they carry the endpoint's token
			logger.Debugf("vkcalls: invalid signaling frame: %d bytes: %v", len(data), err)
			continue
		}
		if note.Stamp != 0 {
			c.stamp = note.Stamp
		}
		c.deliver(note)
	}
}

func (c *signalingClient) deliver(note notification) {
	if note.Sequence != 0 {
		if loaded, ok := c.pending.LoadAndDelete(note.Sequence); ok {
			if ch, ok := loaded.(chan notification); ok {
				select {
				case ch <- note:
				default:
				}
			}
			return
		}
	}
	if c.keepMember(note) {
		return
	}
	select {
	case c.notifications <- note:
	case <-c.closed:
	default:
		logger.Debugf("vkcalls: notification dropped, queue full")
	}
}

// sends one command frame and waits for its response or error frame
func (c *signalingClient) command(ctx context.Context, name string, payload any) (notification, error) {
	c.writeMu.Lock()
	sequence := c.sequence + 1
	c.sequence = sequence
	// the response can arrive before the write returns: the waiter is in place
	// before the first byte goes out
	ch := make(chan notification, 1)
	c.pending.Store(sequence, ch)
	defer c.pending.Delete(sequence)
	raw, err := orderedCommandFrame(name, sequence, payload)
	if err == nil && len(raw) > signalingWriteBuffer {
		err = fmt.Errorf("%w: %d bytes", ErrSignalingFrameTooLarge, len(raw))
	}
	if err == nil {
		err = c.conn.WriteMessage(ws.TextMessage, raw)
	}
	c.writeMu.Unlock()
	if err != nil {
		return notification{}, fmt.Errorf("vkcalls: signaling write %s: %w", name, err)
	}

	timer := time.NewTimer(commandTimeout)
	defer timer.Stop()
	select {
	case note := <-ch:
		if note.Type == frameTypeError {
			return note, fmt.Errorf("%w: %s", ErrSignalingRejected, name)
		}
		return note, nil
	case <-timer.C:
		return notification{}, fmt.Errorf("%w: %s", ErrSignalingTimeout, name)
	case <-c.closed:
		return notification{}, fmt.Errorf("%w: %s", ErrSignalingClosed, name)
	case <-ctx.Done():
		return notification{}, fmt.Errorf("vkcalls: signaling %s: %w", name, ctx.Err())
	}
}

// renders a command frame with command and sequence first, then the payload's
// own fields
func orderedCommandFrame(name string, sequence int64, payload any) ([]byte, error) {
	nameJSON, err := json.Marshal(name)
	if err != nil {
		return nil, err
	}
	head := append([]byte(`{"command":`), nameJSON...)
	// the SDK's key order, as captured
	head = append(head, fmt.Sprintf(`,"%s":%d,`, fieldSequence, sequence)...)
	body, err := json.Marshal(payload)
	if err != nil {
		return nil, err
	}
	// no payload, or one without fields, closes the frame after the sequence
	if bytes.Equal(body, []byte("null")) || bytes.Equal(body, []byte("{}")) {
		return append(head[:len(head)-1], '}'), nil
	}
	if body[0] != '{' {
		return nil, fmt.Errorf("%w: %s payload is not an object", ErrSignalingPayload, name)
	}
	body = bytes.TrimPrefix(body, []byte{'{'})
	body = bytes.TrimSuffix(body, []byte{'}'})
	out := head
	out = append(out, body...)
	return append(out, '}'), nil
}

// the serialized low-level writer used by pong and hangup
func (c *signalingClient) write(messageType int, data []byte) error {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	return c.conn.WriteMessage(messageType, data)
}

// sends the hangup on a VK_TEAMS socket its silence ended
func (c *signalingClient) leaveIfSilent(err error) {
	var netErr net.Error
	if c.leaveOnSilence && errors.As(err, &netErr) && netErr.Timeout() {
		c.hangup()
	}
}

func (c *signalingClient) hangup() {
	raw, err := json.Marshal(map[string]any{"command": "hangup", fieldSequence: c.sequence + 1, "reason": reasonHungup})
	if err != nil {
		return
	}
	_ = c.write(ws.TextMessage, raw)
}

func (c *signalingClient) shutdown() {
	c.closeOnce.Do(func() {
		_ = c.conn.Close()
		close(c.closed)
		c.pending.Range(func(_, value any) bool {
			if ch, ok := value.(chan notification); ok {
				select {
				case ch <- notification{Type: frameTypeError}:
				default:
				}
			}
			return true
		})
	})
}

func (c *signalingClient) close() {
	c.hangup()
	c.shutdown()
}

func (c *signalingClient) awaitJoin(ctx context.Context) (notification, error) {
	timer := time.NewTimer(connectionTimeout)
	defer timer.Stop()
	for {
		select {
		case note := <-c.notifications:
			if note.Notification == noteConnection {
				return note, nil
			}
		case <-timer.C:
			return notification{}, fmt.Errorf("%w: connection", ErrSignalingTimeout)
		case <-c.closed:
			return notification{}, fmt.Errorf("%w: connection", ErrSignalingClosed)
		case <-ctx.Done():
			return notification{}, fmt.Errorf("vkcalls: connection wait: %w", ctx.Err())
		}
	}
}

// consumes the socket's notifications until they end, so a signaling-only
// guest's queue never fills
func (c *signalingClient) drainNotifications() {
	for {
		select {
		case <-c.notifications:
		case <-c.membersTold:
			c.takeMembers()
		case <-c.closed:
			return
		}
	}
}

// ends when the conversation stands in SERVER topology
func (c *signalingClient) waitServerTopology(ctx context.Context, connection notification) error {
	waited := false
	for connection.Conversation == nil || connection.Conversation.Topology != topologyServer {
		if !waited {
			waited = true
			logger.Debugf("vkcalls: conversation opened outside SERVER topology; " +
				"waiting for the switch a second participant triggers")
		}
		select {
		case note := <-c.notifications:
			switch {
			case note.Notification == noteTopology && note.Topology == topologyServer:
				// the connection note's participant list is stale now; the run
				// loop learns every join as its own notification
				return nil
			case note.Notification == noteConnection:
				connection = note
			}
		case <-c.closed:
			return fmt.Errorf("%w: waiting for SERVER topology", ErrSignalingClosed)
		case <-ctx.Done():
			return fmt.Errorf("%w: %w", ErrSignalingNotServer, ctx.Err())
		}
	}
	return nil
}

// returns the numeric ids of participants that are still in the conversation,
// as decimal strings (json.Number-safe)
func participantIDs(note notification, self string) []string {
	if note.Conversation == nil {
		return nil
	}
	var out []string
	for _, p := range note.Conversation.Participants {
		if p.State == reasonHungup || p.State == "REJECTED" {
			continue
		}
		id, err := decimalID(p.ID)
		if err != nil || id == self {
			continue
		}
		out = append(out, id)
	}
	return out
}

func decimalID(v any) (string, error) {
	switch t := v.(type) {
	case float64:
		if t != float64(int64(t)) {
			return "", fmt.Errorf("%w: non-integer", ErrParticipantID)
		}
		return strconv.FormatInt(int64(t), 10), nil
	case string:
		if _, err := strconv.ParseInt(t, 10, 64); err != nil {
			return "", fmt.Errorf("%w: non-numeric", ErrParticipantID)
		}
		return t, nil
	default:
		return "", fmt.Errorf("%w: unsupported type", ErrParticipantID)
	}
}
