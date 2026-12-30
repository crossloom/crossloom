// package ws is the client side of websocket, rfc 6455, without extensions
package ws

import (
	"bufio"
	"context"
	"crypto/rand"
	"crypto/sha1"
	"crypto/tls"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"
)

const (
	TextMessage   = 1
	BinaryMessage = 2
	CloseMessage  = 8
	PingMessage   = 9
	PongMessage   = 10
)

const (
	CloseNormalClosure = 1000
	closeNoStatus      = 1005
	closeTooBig        = 1009
)

const controlWait = time.Second

var (
	ErrBadHandshake = errors.New("websocket: bad handshake")
	ErrReadLimit    = errors.New("websocket: message over the read limit")
	errProtocol     = errors.New("websocket: protocol error")
)

// what the reader gets after the peer's close frame
type CloseError struct {
	Code int
	Text string
}

func (e *CloseError) Error() string {
	return fmt.Sprintf("websocket: close %d %s", e.Code, e.Text)
}

type Dialer struct {
	NetDialContext   func(ctx context.Context, network, addr string) (net.Conn, error)
	TLSClientConfig  *tls.Config
	HandshakeTimeout time.Duration
	Subprotocols     []string
}

func (d *Dialer) Dial(rawURL string, h http.Header) (*Conn, *http.Response, error) {
	return d.DialContext(context.Background(), rawURL, h)
}

// returns the response too when the server answered with something else than a
// switch; its body holds up to 1 KiB
func (d *Dialer) DialContext(ctx context.Context, rawURL string, h http.Header) (*Conn, *http.Response, error) {
	u, err := url.Parse(rawURL)
	if err != nil {
		return nil, nil, fmt.Errorf("websocket: %w", err)
	}
	secure := false
	switch u.Scheme {
	case "ws", "http":
		u.Scheme = "http"
	case "wss", "https":
		u.Scheme, secure = "https", true
	default:
		return nil, nil, fmt.Errorf("websocket: scheme %q", u.Scheme)
	}
	if d.HandshakeTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, d.HandshakeTimeout)
		defer cancel()
	}

	port := u.Port()
	if port == "" {
		port = map[bool]string{false: "80", true: "443"}[secure]
	}
	dial := d.NetDialContext
	if dial == nil {
		dial = (&net.Dialer{}).DialContext
	}
	nc, err := dial(ctx, "tcp", net.JoinHostPort(u.Hostname(), port))
	if err != nil {
		return nil, nil, err
	}
	stop := context.AfterFunc(ctx, func() { nc.Close() })
	c, resp, err := d.open(ctx, nc, u, h, secure)
	if !stop() && err == nil {
		err = ctx.Err()
	}
	if err != nil {
		if ctx.Err() != nil {
			err = fmt.Errorf("websocket: %w (%w)", ctx.Err(), err)
		}
		nc.Close()
		return nil, resp, err
	}
	return c, resp, nil
}

func (d *Dialer) open(
	ctx context.Context, nc net.Conn, u *url.URL, h http.Header, secure bool,
) (*Conn, *http.Response, error) {
	if secure {
		cfg := &tls.Config{}
		if d.TLSClientConfig != nil {
			cfg = d.TLSClientConfig.Clone()
		}
		if cfg.ServerName == "" {
			cfg.ServerName = u.Hostname()
		}
		cfg.NextProtos = []string{"http/1.1"}
		tc := tls.Client(nc, cfg)
		if err := tc.HandshakeContext(ctx); err != nil {
			return nil, nil, err
		}
		nc = tc
	}

	var nonce [16]byte
	_, _ = rand.Read(nonce[:])
	key := base64.StdEncoding.EncodeToString(nonce[:])
	req := &http.Request{
		Method: http.MethodGet, URL: u, Host: u.Host, Header: http.Header{},
		Proto: "HTTP/1.1", ProtoMajor: 1, ProtoMinor: 1,
	}
	for k, v := range h {
		if strings.EqualFold(k, "Host") {
			if len(v) > 0 {
				req.Host = v[0]
			}
			continue
		}
		req.Header[k] = v
	}
	req.Header.Set("Upgrade", "websocket")
	req.Header.Set("Connection", "Upgrade")
	req.Header["Sec-WebSocket-Key"] = []string{key}
	req.Header["Sec-WebSocket-Version"] = []string{"13"}
	if len(d.Subprotocols) > 0 {
		req.Header["Sec-WebSocket-Protocol"] = []string{strings.Join(d.Subprotocols, ", ")}
	}
	if err := req.Write(nc); err != nil {
		return nil, nil, err
	}

	r := bufio.NewReaderSize(nc, 4096)
	resp, err := http.ReadResponse(r, req)
	if err != nil {
		return nil, nil, err
	}
	sum := sha1.Sum([]byte(key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"))
	if resp.StatusCode != http.StatusSwitchingProtocols ||
		!strings.EqualFold(resp.Header.Get("Upgrade"), "websocket") ||
		resp.Header.Get("Sec-Websocket-Accept") != base64.StdEncoding.EncodeToString(sum[:]) {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		resp.Body = io.NopCloser(strings.NewReader(string(body)))
		return nil, resp, fmt.Errorf("%w: status %d", ErrBadHandshake, resp.StatusCode)
	}
	resp.Body = http.NoBody
	return &Conn{nc: nc, r: r, busy: make(chan struct{}, 1), protocol: resp.Header.Get("Sec-Websocket-Protocol")}, resp, nil
}

type Conn struct {
	nc       net.Conn
	r        *bufio.Reader
	protocol string
	limit    int64
	onPong   func(string) error
	err      error // of the reader, for good

	busy      chan struct{} // a lock that can be given up on
	deadline  time.Time     // of messages
	closeSent bool
	buf       []byte
}

func (c *Conn) Subprotocol() string { return c.protocol }

func (c *Conn) SetReadLimit(n int64) { c.limit = n }

func (c *Conn) SetReadDeadline(t time.Time) error { return c.nc.SetReadDeadline(t) }

func (c *Conn) SetWriteDeadline(t time.Time) error {
	c.busy <- struct{}{}
	defer c.unlock()
	c.deadline = t
	return nil
}

func (c *Conn) SetPongHandler(f func(string) error) { c.onPong = f }

func (c *Conn) Close() error { return c.nc.Close() }

// answers pings and the close frame on the way. after an error every call
// returns it
func (c *Conn) ReadMessage() (int, []byte, error) {
	if c.err != nil {
		return 0, nil, c.err
	}
	kind, msg, err := c.read()
	c.err = err
	return kind, msg, err
}

func (c *Conn) read() (int, []byte, error) {
	var msg []byte
	kind := 0
	for {
		var h [8]byte
		if _, err := io.ReadFull(c.r, h[:2]); err != nil {
			return 0, nil, err
		}
		final, op, n := h[0]&0x80 != 0, int(h[0]&0x0f), uint64(h[1]&0x7f)
		if h[0]&0x70 != 0 || h[1]&0x80 != 0 {
			return 0, nil, errProtocol
		}
		switch n {
		case 126:
			if _, err := io.ReadFull(c.r, h[:2]); err != nil {
				return 0, nil, err
			}
			n = uint64(binary.BigEndian.Uint16(h[:]))
		case 127:
			if _, err := io.ReadFull(c.r, h[:]); err != nil {
				return 0, nil, err
			}
			n = binary.BigEndian.Uint64(h[:])
		}

		if op >= CloseMessage {
			if !final || n > 125 {
				return 0, nil, errProtocol
			}
			p := make([]byte, n)
			if _, err := io.ReadFull(c.r, p); err != nil {
				return 0, nil, err
			}
			if err := c.control(op, p); err != nil {
				return 0, nil, err
			}
			continue
		}

		switch {
		case op == 0 && kind == 0, op != 0 && kind != 0, op > BinaryMessage:
			return 0, nil, errProtocol
		case op != 0:
			kind = op
		}
		if c.limit > 0 && n > uint64(c.limit)-uint64(len(msg)) {
			_ = c.WriteControl(CloseMessage, FormatCloseMessage(closeTooBig, ""), time.Now().Add(controlWait))
			return 0, nil, ErrReadLimit
		}
		var err error
		if msg, err = appendN(msg, c.r, n); err != nil {
			return 0, nil, err
		}
		if final {
			return kind, msg, nil
		}
	}
}

// grows with what arrives, not with what the header claims
func appendN(b []byte, r io.Reader, n uint64) ([]byte, error) {
	const step = 64 << 10
	for n > 0 {
		k := int(min(n, step))
		at := len(b)
		b = append(b, make([]byte, k)...)
		if _, err := io.ReadFull(r, b[at:]); err != nil {
			return nil, err
		}
		n -= uint64(k)
	}
	return b, nil
}

func (c *Conn) control(op int, p []byte) error {
	switch op {
	case PingMessage:
		// a failed write shows at the next message
		_ = c.WriteControl(PongMessage, p, time.Now().Add(controlWait))
	case PongMessage:
		if c.onPong != nil {
			return c.onPong(string(p))
		}
	case CloseMessage:
		e := &CloseError{Code: closeNoStatus}
		if len(p) >= 2 {
			e.Code, e.Text = int(binary.BigEndian.Uint16(p)), string(p[2:])
			p = p[:2]
		}
		_ = c.WriteControl(CloseMessage, p, time.Now().Add(controlWait))
		return e
	default:
		return errProtocol
	}
	return nil
}

func (c *Conn) ReadJSON(v any) error {
	_, p, err := c.ReadMessage()
	if err != nil {
		return err
	}
	return json.Unmarshal(p, v)
}

func (c *Conn) WriteMessage(kind int, p []byte) error {
	c.busy <- struct{}{}
	defer c.unlock()
	return c.write(kind, p, c.deadline)
}

func (c *Conn) unlock() { <-c.busy }

func (c *Conn) WriteJSON(v any) error {
	p, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return c.WriteMessage(TextMessage, p)
}

func (c *Conn) WriteControl(kind int, p []byte, deadline time.Time) error {
	t := time.NewTimer(time.Until(deadline))
	defer t.Stop()
	select {
	case c.busy <- struct{}{}:
	case <-t.C:
		return os.ErrDeadlineExceeded
	}
	defer c.unlock()
	return c.write(kind, p, deadline)
}

func (c *Conn) write(op int, p []byte, deadline time.Time) error {
	if c.closeSent {
		return net.ErrClosed
	}
	c.closeSent = op == CloseMessage

	b := append(c.buf[:0], 0x80|byte(op))
	switch n := len(p); {
	case n < 126:
		b = append(b, 0x80|byte(n))
	case n < 1<<16:
		b = binary.BigEndian.AppendUint16(append(b, 0x80|126), uint16(n))
	default:
		b = binary.BigEndian.AppendUint64(append(b, 0x80|127), uint64(n))
	}
	var mask [4]byte
	_, _ = rand.Read(mask[:])
	b = append(b, mask[:]...)
	at := len(b)
	b = append(b, p...)
	for i := range b[at:] {
		b[at+i] ^= mask[i&3]
	}
	if cap(b) <= 64<<10 {
		c.buf = b
	}

	if err := c.nc.SetWriteDeadline(deadline); err != nil {
		return err
	}
	_, err := c.nc.Write(b)
	return err
}

func FormatCloseMessage(code int, text string) []byte {
	return append(binary.BigEndian.AppendUint16(nil, uint16(code)), text...)
}
