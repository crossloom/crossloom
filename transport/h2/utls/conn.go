package utls

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"golang.org/x/net/http2"
	"golang.org/x/net/http2/hpack"

	"github.com/crossloom/crossloom/transport/h2"
	"github.com/crossloom/crossloom/transport/h2/utls/profile"
	"github.com/crossloom/crossloom/transport/internal/deadline"
	"github.com/crossloom/crossloom/transport/internal/pool"
)

// the client side of an http/2 connection (rfc 9113) that frames like the
// browser. every stream is a post request
type conn struct {
	net.Conn
	p    *profile.Profile
	url  *url.URL
	r    *http2.Framer
	done chan struct{}

	// writers of frames. taken before mu
	wmu  sync.Mutex
	wbuf []byte
	hbuf bytes.Buffer
	henc *hpack.Encoder

	mu      sync.Mutex
	changed *sync.Cond // a stream may open or send again
	streams map[uint32]*stream
	nextID  uint32
	max     uint32 // streams at once
	win     int64  // of the connection, for sending
	initial int64  // of new streams, for sending
	unacked uint32 // received since the last window update
	control []byte // frames waiting for the control writer
	wake    chan struct{}
	pinged  time.Time // a ping without an answer
	heard   time.Time // last frame
	retired bool
	err     error
}

const (
	defaultWindow = 65535
	// until the settings of the server arrive
	defaultStreams = 100
	frameHeaderLen = 9
)

func newConn(nc net.Conn, p *profile.Profile, u *url.URL, keepalive time.Duration) (*conn, error) {
	c := &conn{
		Conn: nc, p: p, url: u, done: make(chan struct{}),
		streams: map[uint32]*stream{}, nextID: 1, max: defaultStreams,
		win: defaultWindow, initial: defaultWindow,
		wake: make(chan struct{}, 1), heard: time.Now(),
	}
	c.changed = sync.NewCond(&c.mu)
	c.henc = hpack.NewEncoder(&c.hbuf)
	c.r = http2.NewFramer(nil, bufio.NewReaderSize(nc, 64<<10))
	c.r.SetReuseFrames()
	c.r.ReadMetaHeaders = hpack.NewDecoder(p.Setting(uint16(http2.SettingHeaderTableSize), 4096), nil)

	var b bytes.Buffer
	b.WriteString(http2.ClientPreface)
	f := http2.NewFramer(&b, nil)
	var s []http2.Setting
	for _, x := range p.Settings {
		s = append(s, http2.Setting{ID: http2.SettingID(x.ID), Val: x.Value})
	}
	_ = f.WriteSettings(s...)
	_ = f.WriteWindowUpdate(0, p.Window)
	if _, err := nc.Write(b.Bytes()); err != nil {
		return nil, err
	}
	go c.readLoop()
	go c.controlLoop(keepalive)
	return c, nil
}

func (c *conn) Done() <-chan struct{} { return c.done }

func (c *conn) Close() error {
	c.fail(net.ErrClosed)
	return nil
}

// ends the connection and all streams
func (c *conn) fail(err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.err != nil {
		return
	}
	c.err = err
	close(c.done)
	for id, s := range c.streams {
		s.end(fmt.Errorf("h2: %w", err))
		delete(c.streams, id)
	}
	c.changed.Broadcast()
	go c.Conn.Close()
}

func (c *conn) Open(context.Context) (pool.Stream, error) { return nil, errors.ErrUnsupported }

// request sends r and does not wait for the response
func (c *conn) request(ctx context.Context, r *h2.Request) (pool.Stream, error) {
	stop := context.AfterFunc(ctx, func() {
		c.mu.Lock()
		defer c.mu.Unlock()
		c.changed.Broadcast()
	})
	defer stop()

	// ids have to be sent in order
	c.mu.Lock()
	for {
		if ctx.Err() != nil {
			c.mu.Unlock()
			return nil, ctx.Err()
		}
		if c.err != nil || c.retired || c.nextID > 1<<31-1 {
			c.mu.Unlock()
			return nil, pool.ErrRetired
		}
		if len(c.streams) < int(c.max) {
			if c.wmu.TryLock() {
				break
			}
			c.mu.Unlock()
			c.wmu.Lock()
			c.mu.Lock()
			if len(c.streams) < int(c.max) && c.err == nil && !c.retired {
				break
			}
			c.wmu.Unlock()
			continue
		}
		c.changed.Wait()
	}
	s := &stream{c: c, id: c.nextID, win: c.initial, sent: r.Length == 0}
	s.readable, s.writable = sync.NewCond(&c.mu), sync.NewCond(&c.mu)
	c.nextID += 2
	c.streams[s.id] = s
	c.mu.Unlock()
	err := c.writeRequest(s.id, r)
	c.wmu.Unlock()
	if err != nil {
		c.fail(err)
		return nil, pool.ErrRetired
	}
	return s, nil
}

func (c *conn) writeRequest(id uint32, r *h2.Request) error {
	c.hbuf.Reset()
	field := func(name, value string) { _ = c.henc.WriteField(hpack.HeaderField{Name: name, Value: value}) }
	vars := strings.NewReplacer("{host}", c.url.Host, "{path}", r.Path, "{length}", strconv.FormatInt(r.Length, 10))
	of := map[string]bool{}
	for _, h := range c.p.Headers {
		name, value := h[0], vars.Replace(h[1])
		of[name] = true
		own, changed := r.Header[name]
		switch {
		case name == ":method":
			value = r.Method
		case changed:
			value = own
		case name == "content-length" && r.Length <= 0,
			r.Length == 0 && (name == "content-type" || name == "origin"):
			continue
		}
		if value != "" {
			field(name, value)
		}
	}
	for _, name := range slices.Sorted(maps.Keys(r.Header)) {
		if !of[name] && r.Header[name] != "" {
			field(name, r.Header[name])
		}
	}
	var b bytes.Buffer
	f := http2.NewFramer(&b, nil)
	_ = f.WriteHeaders(http2.HeadersFrameParam{
		StreamID: id, BlockFragment: c.hbuf.Bytes(), EndHeaders: true, EndStream: r.Length == 0,
		Priority: http2.PriorityParam{Weight: c.p.Weight, Exclusive: c.p.Exclusive},
	})
	if c.p.StreamWindow > 0 {
		_ = f.WriteWindowUpdate(id, c.p.StreamWindow)
	}
	_, err := c.Conn.Write(b.Bytes())
	return err
}

// one frame is one tls record
func (c *conn) writeData(id uint32, p []byte, end bool) error {
	c.wmu.Lock()
	defer c.wmu.Unlock()
	n, flags := len(p), byte(0)
	if end {
		flags = byte(http2.FlagDataEndStream)
	}
	b := append(c.wbuf[:0], byte(n>>16), byte(n>>8), byte(n), byte(http2.FrameData), flags,
		byte(id>>24), byte(id>>16), byte(id>>8), byte(id))
	b = append(b, p...)
	c.wbuf = b
	_, err := c.Conn.Write(b)
	if err != nil {
		c.fail(err)
	}
	return err
}

// the reader must not wait for the socket to take a frame, so answers go
// through another goroutine. called with mu
func (c *conn) queue(write func(*http2.Framer)) {
	b := bytes.NewBuffer(c.control)
	write(http2.NewFramer(b, nil))
	c.control = b.Bytes()
	select {
	case c.wake <- struct{}{}:
	default:
	}
}

func (c *conn) controlLoop(keepalive time.Duration) {
	var tick <-chan time.Time
	if keepalive > 0 {
		t := time.NewTicker(keepalive)
		defer t.Stop()
		tick = t.C
	}
	for {
		select {
		case <-c.done:
			return
		case <-c.wake:
		case <-tick:
			c.mu.Lock()
			quiet := time.Since(c.heard) >= keepalive
			dead := quiet && !c.pinged.IsZero()
			if quiet && !dead {
				c.pinged = time.Now()
				c.queue(func(f *http2.Framer) { _ = f.WritePing(false, [8]byte{}) })
			}
			c.mu.Unlock()
			if dead {
				c.fail(errors.New("no answer to a ping"))
				return
			}
		}
		c.wmu.Lock()
		c.mu.Lock()
		b := c.control
		c.control = nil
		c.mu.Unlock()
		var err error
		if len(b) > 0 {
			_, err = c.Conn.Write(b)
		}
		c.wmu.Unlock()
		if err != nil {
			c.fail(err)
			return
		}
	}
}

func (c *conn) readLoop() {
	for {
		f, err := c.r.ReadFrame()
		if err == nil {
			err = c.handle(f)
		} else if se := (http2.StreamError{}); errors.As(err, &se) {
			c.mu.Lock()
			c.reset(se.StreamID, err)
			c.mu.Unlock()
			continue
		}
		if err != nil {
			c.fail(err)
			return
		}
	}
}

func (c *conn) handle(f http2.Frame) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.heard, c.pinged = time.Now(), time.Time{}
	id := f.Header().StreamID
	s := c.streams[id]
	switch f := f.(type) {
	case *http2.DataFrame:
		n := f.Header().Length
		c.unacked += n
		if c.unacked >= c.p.WindowUpdate {
			n := c.unacked
			c.unacked = 0
			c.queue(func(f *http2.Framer) { _ = f.WriteWindowUpdate(0, n) })
		}
		if s == nil {
			return nil
		}
		if s.status == 0 {
			return errors.New("data before headers")
		}
		s.received(f.Data(), n)
		if f.StreamEnded() {
			s.finish(io.EOF)
		}
	case *http2.MetaHeadersFrame:
		if s == nil {
			return nil
		}
		if s.status == 0 {
			if st := f.PseudoValue("status"); st == "200" {
				s.status = 200
				for _, h := range f.RegularFields() {
					if h.Name == "content-encoding" && h.Value != "identity" {
						c.reset(id, h2.EncodingError(h.Value))
						return nil
					}
				}
			} else if !strings.HasPrefix(st, "1") {
				c.reset(id, h2.StatusError(st))
				return nil
			}
		}
		if f.StreamEnded() {
			s.finish(io.EOF)
		}
	case *http2.RSTStreamFrame:
		if s == nil {
			return nil
		}
		if f.ErrCode == http2.ErrCodeNo && s.ended {
			// the server does not want the rest of the request
			s.sent = true
			s.writeErr = io.ErrClosedPipe
			s.writable.Broadcast()
			c.forget(s)
			return nil
		}
		s.end(fmt.Errorf("h2: stream reset: %v", f.ErrCode))
		c.forget(s)
	case *http2.SettingsFrame:
		if f.IsAck() {
			return nil
		}
		err := f.ForeachSetting(func(x http2.Setting) error {
			switch x.ID {
			case http2.SettingInitialWindowSize:
				d := int64(x.Val) - c.initial
				c.initial += d
				for _, s := range c.streams {
					s.win += d
					s.writable.Broadcast()
				}
			case http2.SettingMaxConcurrentStreams:
				c.max = x.Val
			case http2.SettingHeaderTableSize:
				// the encoder is used under wmu
				go func() {
					c.wmu.Lock()
					defer c.wmu.Unlock()
					c.henc.SetMaxDynamicTableSizeLimit(x.Val)
				}()
			}
			return x.Valid()
		})
		c.queue(func(f *http2.Framer) { _ = f.WriteSettingsAck() })
		c.changed.Broadcast()
		return err
	case *http2.WindowUpdateFrame:
		if id == 0 {
			c.win += int64(f.Increment)
			for _, s := range c.streams {
				s.writable.Broadcast()
			}
		} else if s != nil {
			s.win += int64(f.Increment)
			s.writable.Broadcast()
		}
	case *http2.PingFrame:
		if !f.IsAck() {
			data := f.Data
			c.queue(func(f *http2.Framer) { _ = f.WritePing(true, data) })
		}
	case *http2.GoAwayFrame:
		c.retired = true
		for id, s := range c.streams {
			if id > f.LastStreamID {
				s.end(h2.ErrRefused)
				c.forget(s)
			}
		}
		c.changed.Broadcast()
	}
	return nil
}

// called with mu, like those below
func (c *conn) reset(id uint32, err error) {
	c.queue(func(f *http2.Framer) { _ = f.WriteRSTStream(id, http2.ErrCodeCancel) })
	if s := c.streams[id]; s != nil {
		s.end(err)
		c.forget(s)
	}
}

func (c *conn) forget(s *stream) {
	delete(c.streams, s.id)
	c.changed.Broadcast()
}

type stream struct {
	c  *conn
	id uint32

	// everything below under c.mu
	readable, writable *sync.Cond
	status             int
	buf                [][]byte
	off                int // read from buf[0]
	win                int64
	unacked            uint32
	ended              bool // the response
	sent               bool // the request
	closed             bool
	readErr, writeErr  error
	readBy, writeBy    deadline.Deadline
}

var chunks = sync.Pool{New: func() any { return new([16 << 10]byte) }}

func (s *stream) received(p []byte, length uint32) {
	// padding is never read
	s.unacked += length - uint32(len(p))
	if s.closed {
		return
	}
	for len(p) > 0 {
		if n := len(s.buf); n == 0 || cap(s.buf[n-1]) == len(s.buf[n-1]) {
			s.buf = append(s.buf, chunks.Get().(*[16 << 10]byte)[:0])
		}
		last := &s.buf[len(s.buf)-1]
		n := min(len(p), cap(*last)-len(*last))
		*last = append(*last, p[:n]...)
		p = p[n:]
	}
	s.readable.Broadcast()
}

// the response is complete
func (s *stream) finish(err error) {
	s.ended = true
	if s.readErr == nil {
		s.readErr = err
	}
	s.readable.Broadcast()
	if s.sent {
		s.c.forget(s)
	}
}

func (s *stream) end(err error) {
	if s.readErr == nil {
		s.readErr = err
	}
	if s.writeErr == nil {
		s.writeErr = err
	}
	s.ended, s.sent = true, true
	s.readable.Broadcast()
	s.writable.Broadcast()
}

func (s *stream) Read(p []byte) (int, error) {
	c := s.c
	c.mu.Lock()
	defer c.mu.Unlock()
	for {
		switch {
		case s.closed:
			return 0, net.ErrClosed
		case s.readBy.Expired:
			return 0, os.ErrDeadlineExceeded
		case len(p) == 0:
			return 0, nil
		case len(s.buf) > 0:
			n := s.take(p)
			s.unacked += uint32(n)
			if s.unacked >= c.p.StreamUpdate && !s.ended {
				n := s.unacked
				s.unacked = 0
				c.queue(func(f *http2.Framer) { _ = f.WriteWindowUpdate(s.id, n) })
			}
			return n, nil
		case s.readErr != nil:
			return 0, s.readErr
		}
		s.readable.Wait()
	}
}

func (s *stream) take(p []byte) (n int) {
	for len(p) > n && len(s.buf) > 0 {
		k := copy(p[n:], s.buf[0][s.off:])
		n += k
		s.off += k
		if s.off == len(s.buf[0]) {
			s.drop()
		}
	}
	return n
}

func (s *stream) drop() {
	chunks.Put((*[16 << 10]byte)(s.buf[0][:16<<10]))
	s.buf[0] = nil
	s.buf, s.off = s.buf[1:], 0
}

func (s *stream) Write(p []byte) (n int, err error) {
	c := s.c
	for len(p) > 0 {
		c.mu.Lock()
		for s.writeErr == nil && !s.closed && !s.sent && !s.writeBy.Expired && (s.win <= 0 || c.win <= 0) {
			s.writable.Wait()
		}
		switch {
		case s.closed:
			err = net.ErrClosed
		case s.writeErr != nil:
			err = s.writeErr
		case s.sent:
			err = io.ErrClosedPipe
		case s.writeBy.Expired:
			err = os.ErrDeadlineExceeded
		}
		if err != nil {
			c.mu.Unlock()
			return n, err
		}
		k := int(min(int64(len(p)), int64(c.p.Chunk), s.win, c.win))
		s.win -= int64(k)
		c.win -= int64(k)
		c.mu.Unlock()
		if err := c.writeData(s.id, p[:k], false); err != nil {
			return n, err
		}
		n += k
		p = p[k:]
	}
	return n, nil
}

func (s *stream) CloseWrite() error {
	c := s.c
	c.mu.Lock()
	if s.sent || s.closed {
		c.mu.Unlock()
		return nil
	}
	s.sent = true
	s.writable.Broadcast()
	if s.ended {
		c.forget(s)
	}
	c.mu.Unlock()
	return c.writeData(s.id, nil, true)
}

func (s *stream) Close() error {
	c := s.c
	c.mu.Lock()
	defer c.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	for len(s.buf) > 0 {
		s.drop()
	}
	s.readBy.Stop()
	s.writeBy.Stop()
	if !s.ended || !s.sent {
		c.reset(s.id, net.ErrClosed)
	}
	s.readable.Broadcast()
	s.writable.Broadcast()
	return nil
}

func (s *stream) LocalAddr() net.Addr  { return s.c.Conn.LocalAddr() }
func (s *stream) RemoteAddr() net.Addr { return s.c.Conn.RemoteAddr() }

func (s *stream) SetReadDeadline(t time.Time) error {
	s.readBy.Set(s.readable, t)
	return nil
}

func (s *stream) SetWriteDeadline(t time.Time) error {
	s.writeBy.Set(s.writable, t)
	return nil
}

func (s *stream) SetDeadline(t time.Time) error {
	_ = s.SetReadDeadline(t)
	return s.SetWriteDeadline(t)
}
