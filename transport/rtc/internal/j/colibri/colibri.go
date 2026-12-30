// package colibri implements the Jitsi Videobridge bridge channel protocol over
// WebSocket
package colibri

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/crossloom/crossloom/transport/rtc/internal/ws"
)

type Conn struct {
	ws        *ws.Conn
	url       string
	incoming  chan Message
	rawIn     chan []byte // raw WS frame bytes — fast path for high-throughput consumers
	rawEnable atomic.Bool
	outgoing  chan []byte
	closed    chan struct{}
	closeOnce sync.Once
}

const defaultSendQueue = 1024

type Message struct {
	Class   string
	From    string
	To      string
	Fields  map[string]any
	RawJSON []byte
}

// opens a colibri-ws WebSocket and performs the optional ClientHello handshake
func Dial(ctx context.Context, url string, dialer ws.Dialer) (*Conn, error) {
	conn, _, err := dialer.DialContext(ctx, url, nil)
	if err != nil {
		return nil, fmt.Errorf("dial: %w", err)
	}
	conn.SetReadLimit(16 << 20) // 16 MiB
	c := &Conn{
		ws:       conn,
		url:      url,
		incoming: make(chan Message, 64),
		rawIn:    make(chan []byte, 256),
		outgoing: make(chan []byte, defaultSendQueue),
		closed:   make(chan struct{}),
	}
	go c.writeLoop()
	// send ClientHello as required by the protocol
	if err := c.SendJSON(map[string]any{"colibriClass": "ClientHello"}); err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("client hello: %w", err)
	}
	go c.readLoop()
	return c, nil
}

func (c *Conn) writeLoop() {
	for {
		select {
		case <-c.closed:
			return
		case data, ok := <-c.outgoing:
			if !ok {
				return
			}
			if err := c.ws.WriteMessage(ws.TextMessage, data); err != nil {
				return
			}
		}
	}
}

// returns the number of messages currently queued for sending
func (c *Conn) SendQueueDepth() int { return len(c.outgoing) }

func (c *Conn) SendQueueCap() int { return cap(c.outgoing) }

// reports whether the queue has free room (TrySend won't drop)
func (c *Conn) CanSend() bool { return len(c.outgoing) < cap(c.outgoing) }

// returns the WebSocket URL used for this connection
func (c *Conn) URL() string { return c.url }

func (c *Conn) Messages() <-chan Message { return c.incoming }

func (c *Conn) Close() error {
	c.closeOnce.Do(func() { close(c.closed) })
	_ = c.ws.WriteControl(ws.CloseMessage, ws.FormatCloseMessage(ws.CloseNormalClosure, ""),
		time.Now().Add(time.Second))
	return c.ws.Close()
}

func (c *Conn) readLoop() {
	defer close(c.incoming)
	for {
		_, data, err := c.ws.ReadMessage()
		if err != nil {
			return
		}
		// raw fast-path: skip JSON parsing entirely
		if c.rawEnable.Load() {
			cp := append([]byte(nil), data...)
			select {
			case c.rawIn <- cp:
			case <-c.closed:
				return
			default:
				// drop on overflow — caller is too slow
			}
			continue
		}
		var fields map[string]any
		if err := json.Unmarshal(data, &fields); err != nil {
			continue
		}
		class, _ := fields["colibriClass"].(string)
		from, _ := fields["from"].(string)
		to, _ := fields["to"].(string)
		msg := Message{
			Class:   class,
			From:    from,
			To:      to,
			Fields:  fields,
			RawJSON: append([]byte(nil), data...),
		}
		select {
		case c.incoming <- msg:
		case <-c.closed:
			return
		}
	}
}

// switches the read path into raw-frame mode: incoming WS frames are forwarded
// as []byte to RawFrames() and not parsed
func (c *Conn) EnableRawMode() {
	c.rawEnable.Store(true)
}

// returns the channel of raw WS frames (only populated after EnableRawMode)
func (c *Conn) RawFrames() <-chan []byte { return c.rawIn }

func (c *Conn) SendJSON(payload any) error {
	data, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	return c.sendBytes(data)
}

func (c *Conn) sendBytes(data []byte) error {
	select {
	case c.outgoing <- data:
		return nil
	case <-c.closed:
		return fmt.Errorf("connection closed")
	}
}

// non-blocking: returns ErrQueueFull if the outgoing queue has no room
func (c *Conn) trySendBytes(data []byte) error {
	select {
	case c.outgoing <- data:
		return nil
	case <-c.closed:
		return fmt.Errorf("connection closed")
	default:
		return ErrQueueFull
	}
}

var ErrQueueFull = fmt.Errorf("colibri: send queue full")

func (c *Conn) TrySendJSON(payload any) error {
	data, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	return c.trySendBytes(data)
}

func (c *Conn) TrySendRaw(to string, payload []byte) error {
	msg := map[string]any{
		"colibriClass": "EndpointMessage",
		"to":           to,
		"raw":          base64.StdEncoding.EncodeToString(payload),
	}
	return c.TrySendJSON(msg)
}

// sends arbitrary opaque bytes as a single broadcast EndpointMessage
func (c *Conn) SendRaw(to string, payload []byte) error {
	msg := map[string]any{
		"colibriClass": "EndpointMessage",
		"to":           to,
		"raw":          base64.StdEncoding.EncodeToString(payload),
	}
	return c.SendJSON(msg)
}

// sends a JSON-payload EndpointMessage to a specific endpoint or broadcast (to
// == "")
func (c *Conn) SendEndpointMessage(to string, extras map[string]any) error {
	msg := map[string]any{
		"colibriClass": "EndpointMessage",
		"to":           to,
	}
	for k, v := range extras {
		if k == "colibriClass" || k == "to" {
			continue
		}
		msg[k] = v
	}
	return c.SendJSON(msg)
}

// tells the bridge how many remote video streams the client wants to receive
func (c *Conn) SendLastN(n int) error {
	return c.SendJSON(map[string]any{
		"colibriClass": "LastNChangedEvent",
		"lastN":        n,
	})
}

// announces detailed per-source video constraints to the bridge
func (c *Conn) SendReceiverVideoConstraints(constraints map[string]any) error {
	msg := map[string]any{
		"colibriClass": "ReceiverVideoConstraints",
	}
	for k, v := range constraints {
		if k == "colibriClass" {
			continue
		}
		msg[k] = v
	}
	return c.SendJSON(msg)
}

func (c *Conn) SendVideoType(videoType string) error {
	return c.SendJSON(map[string]any{
		"colibriClass": "VideoTypeMessage",
		"videoType":    videoType,
	})
}

// signals the video type for a specific source
func (c *Conn) SendSourceVideoType(sourceName, videoType string) error {
	return c.SendJSON(map[string]any{
		"colibriClass": "SourceVideoTypeMessage",
		"sourceName":   sourceName,
		"videoType":    videoType,
	})
}

// publishes endpoint statistics (bitrate, packet loss, RTT…) to the bridge
func (c *Conn) SendEndpointStats(stats map[string]any) error {
	msg := map[string]any{
		"colibriClass": "EndpointStats",
	}
	for k, v := range stats {
		if k == "colibriClass" {
			continue
		}
		msg[k] = v
	}
	return c.SendJSON(msg)
}

// tells the bridge which audio sources to subscribe to
func (c *Conn) SendReceiverAudioSubscription(mode string, list []string) error {
	msg := map[string]any{
		"colibriClass": "ReceiverAudioSubscription",
		"mode":         mode,
	}
	if mode == "Include" || mode == "Exclude" {
		msg["list"] = list
	}
	return c.SendJSON(msg)
}
