// package shape changes the sizes and times of what a stream sends, so that a
// tls handshake inside of it does not show. it works in frames:
//
//	flags:u8, then for each flag set
//	1 data      len:u16
//	2 padding   len:u16
//	4 ask       time:u16 min:u16 max:u16 pause_min:u16 pause_max:u16
//	            the server should send padding of min to max bytes with
//	            these pauses for the time, all in milliseconds
//	8 end       no more data, like the fin of tcp
//	then data and padding
package shape

import (
	"bufio"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/crossloom/crossloom/pkg/crossloom"
)

const (
	flagData = 1 << iota
	flagPadding
	flagAsk
	flagEnd

	askLen    = 10
	maxHeader = 1 + 2 + 2 + askLen
	maxData   = 32 << 10
)

// Pad makes the first writes of a stream longer
type Pad struct {
	Writes int    `json:"writes"`
	Size   *Range `json:"size"`  // shorter ones get this size
	Extra  *Range `json:"extra"` // longer ones get so much more
}

func (p *Pad) check() error {
	if p.Writes < 1 || p.Size == nil || p.Extra == nil {
		return errors.New("writes, size and extra are required")
	}
	if p.Size.Max > maxData || p.Extra.Max > maxData {
		return fmt.Errorf("size and extra are at most %d", maxData)
	}
	return nil
}

func (p *Pad) padding(n int) int {
	if size := p.Size.pick(); n < size {
		return size - n
	}
	return p.Extra.pick()
}

// Cover makes the start of a stream look like a page being loaded: the first
// bytes of the client leave in pieces the size of requests, and if nothing
// else is going on the server sends padding meanwhile, so that there is
// something between them
type Cover struct {
	First     int                `json:"first"`
	Up        *Range             `json:"up"`
	UpPause   *DurationRange     `json:"up_pause"`
	Idle      crossloom.Duration `json:"idle"`
	Time      *DurationRange     `json:"time"`
	Down      *Range             `json:"down"`
	DownPause *DurationRange     `json:"down_pause"`
}

func (c *Cover) check() error {
	if c.First < 1 || c.Up == nil || c.UpPause == nil || c.Time == nil || c.Down == nil || c.DownPause == nil {
		return errors.New("first, up, up_pause, idle, time, down and down_pause are required")
	}
	if c.Up.Min < 1 || c.Up.Max > maxData || c.Down.Max > maxData {
		return fmt.Errorf("up and down are at most %d, and up at least 1", maxData)
	}
	if c.Time.Max > time.Minute || c.DownPause.Max > time.Minute {
		return errors.New("time and down_pause are at most a minute")
	}
	return nil
}

func (c *Cover) ask() []byte {
	b := make([]byte, 0, askLen)
	for _, n := range []int{
		int(c.Time.pick().Milliseconds()), c.Down.Min, c.Down.Max,
		int(c.DownPause.Min.Milliseconds()), int(c.DownPause.Max.Milliseconds()),
	} {
		b = binary.BigEndian.AppendUint16(b, uint16(n))
	}
	return b
}

// Shape is one side of a transport. nil changes nothing
type Shape struct {
	pad    *Pad
	cover  *Cover
	active atomic.Int64 // when data was last seen, unix nanoseconds
}

func New(s crossloom.Spec) (*Shape, error) {
	switch s.Type {
	case "", "none":
		return nil, crossloom.DecodeSettings(s.Settings, &struct{}{})
	case "pad":
		p := &Pad{}
		if err := crossloom.DecodeSettings(s.Settings, p); err != nil {
			return nil, err
		}
		if err := p.check(); err != nil {
			return nil, fmt.Errorf("shape: pad: %w", err)
		}
		return &Shape{pad: p}, nil
	case "cover":
		c := &Cover{}
		if err := crossloom.DecodeSettings(s.Settings, c); err != nil {
			return nil, err
		}
		if err := c.check(); err != nil {
			return nil, fmt.Errorf("shape: cover: %w", err)
		}
		return &Shape{cover: c}, nil
	}
	return nil, errors.New("shape must be none, pad or cover")
}

func (s *Shape) Client(c net.Conn, err error) (net.Conn, error) {
	if s == nil || err != nil {
		return c, err
	}
	idle := time.Since(time.Unix(0, s.active.Load()))
	s.active.Store(time.Now().UnixNano())
	f := s.wrap(c)
	if s.cover != nil && idle >= time.Duration(s.cover.Idle) {
		f.ask = s.cover.ask()
	}
	return f, nil
}

func (s *Shape) Server(c net.Conn, err error) (net.Conn, error) {
	if s == nil || err != nil {
		return c, err
	}
	f := s.wrap(c)
	f.server = true
	return f, nil
}

func (s *Shape) wrap(c net.Conn) *conn {
	return &conn{Conn: c, s: s, r: bufio.NewReaderSize(c, 16<<10), closed: make(chan struct{})}
}

type conn struct {
	net.Conn
	s      *Shape
	server bool
	closed chan struct{}
	once   sync.Once

	r    *bufio.Reader
	data int  // left of the current frame
	skip int  // padding after it
	end  bool // the frame is the last with data

	wmu    sync.Mutex
	ask    []byte // goes with the first frame
	writes int
	sent   int // bytes, while they are counted
	ended  bool
}

func (c *conn) Read(p []byte) (int, error) {
	for c.data == 0 {
		if c.skip > 0 {
			if _, err := c.r.Discard(c.skip); err != nil {
				return 0, unexpected(err)
			}
			c.skip = 0
		}
		if c.end {
			return 0, io.EOF
		}
		if err := c.header(); err != nil {
			return 0, err
		}
	}
	if len(p) == 0 {
		return 0, nil
	}
	n, err := c.r.Read(p[:min(len(p), c.data)])
	c.data -= n
	c.s.active.Store(time.Now().UnixNano())
	return n, unexpected(err)
}

// a stream has to finish with an end frame
func unexpected(err error) error {
	if err == io.EOF {
		return io.ErrUnexpectedEOF
	}
	return err
}

func (c *conn) header() error {
	field := func(n int) (int, error) {
		var b [2]byte
		_, err := io.ReadFull(c.r, b[2-n:])
		return int(binary.BigEndian.Uint16(b[:])), unexpected(err)
	}
	flags, err := field(1)
	if err != nil {
		return err
	}
	if flags&flagData != 0 {
		if c.data, err = field(2); err != nil {
			return err
		}
	}
	if flags&flagPadding != 0 {
		if c.skip, err = field(2); err != nil {
			c.data = 0
			return err
		}
	}
	if flags&flagAsk != 0 {
		var b [askLen]byte
		if _, err := io.ReadFull(c.r, b[:]); err != nil {
			c.data = 0
			return unexpected(err)
		}
		if c.server {
			go c.answer(b)
		}
	}
	c.end = flags&flagEnd != 0
	return nil
}

var buffers = sync.Pool{New: func() any { return new([maxHeader + 2*maxData]byte) }}

// called with wmu
func (c *conn) frame(data []byte, padding int, end bool) error {
	buf := buffers.Get().(*[maxHeader + 2*maxData]byte)
	defer buffers.Put(buf)
	b := append(buf[:0], 0)
	if len(data) > 0 {
		b[0] |= flagData
		b = binary.BigEndian.AppendUint16(b, uint16(len(data)))
	}
	if padding > 0 {
		b[0] |= flagPadding
		b = binary.BigEndian.AppendUint16(b, uint16(padding))
	}
	if c.ask != nil {
		b[0] |= flagAsk
		b = append(b, c.ask...)
		c.ask = nil
	}
	if end {
		b[0] |= flagEnd
	}
	b = append(b, data...)
	n := len(b)
	b = b[:n+padding]
	clear(b[n:])
	_, err := c.Conn.Write(b)
	return err
}

func (c *conn) Write(p []byte) (n int, err error) {
	c.wmu.Lock()
	defer c.wmu.Unlock()
	if c.ended {
		return 0, io.ErrClosedPipe
	}
	c.s.active.Store(time.Now().UnixNano())
	c.writes++
	if v := c.s.cover; v != nil && !c.server && c.sent < v.First {
		n, err = c.pieces(p[:min(len(p), v.First-c.sent)], v)
		p = p[n:]
	}
	for len(p) > 0 && err == nil {
		k := min(len(p), maxData)
		if err = c.frame(p[:k], c.padding(k), false); err == nil {
			n += k
			c.sent += k
			p = p[k:]
		}
	}
	return n, err
}

// for a frame with n bytes of data
func (c *conn) padding(n int) int {
	switch p, v := c.s.pad, c.s.cover; {
	case p != nil && c.writes <= p.Writes:
		return p.padding(n)
	case v != nil && c.sent < v.First && c.server:
		return max(0, v.Down.pick()-n)
	case v != nil && c.sent < v.First:
		return max(0, v.Up.pick()-n)
	}
	return 0
}

func (c *conn) pieces(p []byte, v *Cover) (n int, err error) {
	for {
		size := v.Up.pick()
		k := min(len(p), size)
		if err := c.frame(p[:k], size-k, false); err != nil {
			return n, err
		}
		n += k
		c.sent += k
		if p = p[k:]; len(p) == 0 {
			return n, nil
		}
		select {
		case <-time.After(v.UpPause.pick()):
		case <-c.closed:
			return n, net.ErrClosed
		}
	}
}

func (c *conn) CloseWrite() error {
	c.wmu.Lock()
	defer c.wmu.Unlock()
	return c.finish()
}

func (c *conn) finish() error {
	if c.ended {
		return nil
	}
	c.ended = true
	err := c.frame(nil, c.padding(0), true)
	// the server may have to answer yet
	if w, ok := c.Conn.(interface{ CloseWrite() error }); ok && !c.server {
		err = errors.Join(err, w.CloseWrite())
	}
	return err
}

func (c *conn) Close() error {
	c.once.Do(func() { close(c.closed) })
	return c.Conn.Close()
}

// the padding a client asked for
func (c *conn) answer(ask [askLen]byte) {
	n := func(i int) int { return int(binary.BigEndian.Uint16(ask[2*i:])) }
	size, pause := Range{n(1), n(2)}, Range{n(3), n(4)}
	if size.Max < size.Min || size.Max > maxData || pause.Max < pause.Min {
		return
	}
	for end := time.Now().Add(time.Duration(n(0)) * time.Millisecond); time.Now().Before(end); {
		c.wmu.Lock()
		err := io.ErrClosedPipe
		if !c.ended {
			err = c.frame(nil, size.pick(), false)
		}
		c.wmu.Unlock()
		if err != nil {
			return
		}
		select {
		case <-time.After(time.Duration(pause.pick()) * time.Millisecond):
		case <-c.closed:
			return
		}
	}
}

// Range is "min-max", a random number between them each time
type Range struct{ Min, Max int }

func (r Range) pick() int { return r.Min + rand.IntN(r.Max-r.Min+1) }

func (r *Range) UnmarshalJSON(b []byte) error {
	var s string
	if json.Unmarshal(b, &s) != nil {
		s = string(b) // a single number
	}
	if n, err := fmt.Sscanf(s+"\n", "%d-%d\n", &r.Min, &r.Max); err != nil || n != 2 {
		if n, err := fmt.Sscanf(s+"\n", "%d\n", &r.Min); err != nil || n != 1 {
			return fmt.Errorf("range %q is not min-max", s)
		}
		r.Max = r.Min
	}
	if r.Min < 0 || r.Max < r.Min {
		return fmt.Errorf("range %q is not min-max", s)
	}
	return nil
}

func (r Range) MarshalJSON() ([]byte, error) { return fmt.Appendf(nil, `"%d-%d"`, r.Min, r.Max), nil }
