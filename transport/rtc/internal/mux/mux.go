// package mux runs many streams over one ordered connection. on the wire it is
// smux version 2
package mux

import (
	"encoding/binary"
	"errors"
	"io"
	"os"
	"sync"
	"sync/atomic"
	"time"
)

const (
	version = 2

	cmdOpen   = 0
	cmdFin    = 1
	cmdData   = 2
	cmdNop    = 3
	cmdWindow = 4

	headerSize = 8
	windowSize = 8

	// what a stream may send before the peer's first window
	firstWindow = 256 << 10

	backlog  = 1024
	openWait = 30 * time.Second
)

var (
	ErrTimeout  = os.ErrDeadlineExceeded
	ErrProtocol = errors.New("mux: protocol error")
	ErrNoIDs    = errors.New("mux: stream ids are used up")
)

type Config struct {
	KeepAliveDisabled bool
	KeepAliveInterval time.Duration
	// silence that closes the session
	KeepAliveTimeout time.Duration
	// longest data frame
	MaxFrameSize int
	// unread bytes of all streams, a frame more at most
	MaxReceiveBuffer int
	// window of a stream
	MaxStreamBuffer int
}

func (c *Config) check() error {
	switch {
	case !c.KeepAliveDisabled && (c.KeepAliveInterval <= 0 || c.KeepAliveTimeout < c.KeepAliveInterval):
		return errors.New("mux: bad keepalive")
	case c.MaxFrameSize <= 0 || c.MaxFrameSize > 65535:
		return errors.New("mux: bad frame size")
	case c.MaxStreamBuffer <= 0 || c.MaxStreamBuffer > c.MaxReceiveBuffer || c.MaxReceiveBuffer > 1<<31-1:
		return errors.New("mux: bad buffers")
	}
	return nil
}

type Session struct {
	conn   io.ReadWriteCloser
	config Config

	mu      sync.Mutex
	streams map[uint32]*Stream
	nextID  uint32
	noIDs   bool
	err     error // set before done is closed

	budget atomic.Int64 // MaxReceiveBuffer less the unread bytes
	room   chan struct{}
	heard  atomic.Bool

	// unbuffered, so waiting streams take turns
	control, data chan *frame
	fins          []uint32 // under mu
	finned        chan struct{}
	accept        chan *Stream
	done          chan struct{}
}

type frame struct {
	cmd    byte
	id     uint32
	data   []byte
	copied chan struct{} // data is free
	sent   chan error
}

func Client(conn io.ReadWriteCloser, c *Config) (*Session, error) { return start(conn, c, 1) }

func Server(conn io.ReadWriteCloser, c *Config) (*Session, error) { return start(conn, c, 0) }

func start(conn io.ReadWriteCloser, c *Config, firstID uint32) (*Session, error) {
	if err := c.check(); err != nil {
		return nil, err
	}
	s := &Session{
		conn: conn, config: *c, nextID: firstID,
		streams: make(map[uint32]*Stream),
		room:    make(chan struct{}, 1),
		control: make(chan *frame), data: make(chan *frame),
		finned: make(chan struct{}, 1),
		accept: make(chan *Stream, backlog),
		done:   make(chan struct{}),
	}
	s.budget.Store(int64(c.MaxReceiveBuffer))
	go s.readLoop()
	go s.writeLoop()
	if !c.KeepAliveDisabled {
		go s.keepalive()
	}
	return s, nil
}

func (s *Session) OpenStream() (*Stream, error) {
	s.mu.Lock()
	switch {
	case s.err != nil:
		s.mu.Unlock()
		return nil, s.err
	case s.noIDs:
		s.mu.Unlock()
		return nil, ErrNoIDs
	}
	s.nextID += 2
	s.noIDs = s.nextID+2 < s.nextID
	st := newStream(s, s.nextID)
	s.streams[st.id] = st
	s.mu.Unlock()

	timer := time.NewTimer(openWait)
	defer timer.Stop()
	if err := s.write(s.control, cmdOpen, st.id, nil, timer.C, nil, nil); err != nil {
		s.forget(st.id)
		return nil, err
	}
	return st, nil
}

func (s *Session) AcceptStream() (*Stream, error) {
	select {
	case st := <-s.accept:
		return st, nil
	default:
	}
	select {
	case st := <-s.accept:
		return st, nil
	case <-s.done:
		return nil, s.err
	}
}

func (s *Session) Close() error { return s.fail(io.ErrClosedPipe) }

func (s *Session) CloseChan() <-chan struct{} { return s.done }

func (s *Session) IsClosed() bool {
	select {
	case <-s.done:
		return true
	default:
		return false
	}
}

func (s *Session) NumStreams() int {
	if s.IsClosed() {
		return 0
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.streams)
}

// streams keep what they have received, everything else ends with err
func (s *Session) fail(err error) error {
	s.mu.Lock()
	if s.err != nil {
		s.mu.Unlock()
		return io.ErrClosedPipe
	}
	s.err = err
	close(s.done)
	s.mu.Unlock()
	return s.conn.Close()
}

func (s *Session) stream(id uint32) *Stream {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.streams[id]
}

func (s *Session) forget(id uint32) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.streams, id)
}

// n bytes were read or thrown away
func (s *Session) release(n int) {
	if s.budget.Add(int64(n)) > 0 {
		wake(s.room)
	}
}

func wake(c chan struct{}) {
	select {
	case c <- struct{}{}:
	default:
	}
}

func (s *Session) readLoop() {
	for {
		for s.budget.Load() <= 0 {
			select {
			case <-s.room:
			case <-s.done:
				return
			}
		}
		if err := s.readFrame(); err != nil {
			_ = s.fail(err)
			return
		}
		s.heard.Store(true)
	}
}

func (s *Session) readFrame() error {
	var h [headerSize]byte
	if _, err := io.ReadFull(s.conn, h[:]); err != nil {
		return err
	}
	cmd, n, id := h[1], int(binary.LittleEndian.Uint16(h[2:])), binary.LittleEndian.Uint32(h[4:])
	want := 0
	switch cmd {
	case cmdData:
		want = n
	case cmdWindow:
		want = windowSize
	}
	if h[0] != version || cmd > cmdWindow || n != want {
		return ErrProtocol
	}

	switch cmd {
	case cmdOpen:
		s.mu.Lock()
		if s.streams[id] != nil {
			s.mu.Unlock()
			return nil
		}
		st := newStream(s, id)
		s.streams[id] = st
		s.mu.Unlock()
		select {
		case s.accept <- st:
		case <-s.done:
		}
	case cmdFin:
		if st := s.stream(id); st != nil {
			st.gotFin()
		}
	case cmdData:
		p := make([]byte, n)
		if _, err := io.ReadFull(s.conn, p); err != nil {
			return err
		}
		if st := s.stream(id); st != nil && n > 0 {
			s.budget.Add(-int64(n))
			if !st.push(p) {
				s.release(n)
			}
		}
	case cmdWindow:
		var w [windowSize]byte
		if _, err := io.ReadFull(s.conn, w[:]); err != nil {
			return err
		}
		if st := s.stream(id); st != nil {
			st.gotWindow(binary.LittleEndian.Uint32(w[:]), binary.LittleEndian.Uint32(w[4:]))
		}
	}
	return nil
}

func (s *Session) writeLoop() {
	var b []byte
	send := func(cmd byte, id uint32, p []byte, copied chan struct{}) error {
		b = append(b[:0], version, cmd)
		b = binary.LittleEndian.AppendUint16(b, uint16(len(p)))
		b = binary.LittleEndian.AppendUint32(b, id)
		b = append(b, p...)
		if copied != nil {
			close(copied)
		}
		_, err := s.conn.Write(b)
		return err
	}
	for {
		var f *frame
		select {
		case f = <-s.control:
		default:
			select {
			case f = <-s.control:
			case f = <-s.data:
			case <-s.finned:
			case <-s.done:
				return
			}
		}
		var err error
		if f != nil {
			err = send(f.cmd, f.id, f.data, f.copied)
			f.sent <- err
		} else {
			s.mu.Lock()
			fins := s.fins
			s.fins = nil
			s.mu.Unlock()
			for _, id := range fins {
				if err = send(cmdFin, id, nil, nil); err != nil {
					break
				}
			}
		}
		if err != nil {
			_ = s.fail(err)
			return
		}
	}
}

// goes out after what the stream has written. nobody waits for it: a slow
// connection would hold up every close
func (s *Session) fin(id uint32) {
	s.mu.Lock()
	s.fins = append(s.fins, id)
	s.mu.Unlock()
	select {
	case s.finned <- struct{}{}:
	default:
	}
}

// returns when the frame is written. one given up on may still be sent, but p
// is not used any more
func (s *Session) write(
	queue chan *frame, cmd byte, id uint32, p []byte, timeout <-chan time.Time,
	deadline, closed <-chan struct{},
) error {
	f := &frame{cmd: cmd, id: id, data: p, copied: make(chan struct{}), sent: make(chan error, 1)}
	select {
	case queue <- f:
	case <-s.done:
		return s.err
	case <-timeout:
		return ErrTimeout
	case <-deadline:
		return ErrTimeout
	case <-closed:
		return io.ErrClosedPipe
	}
	<-f.copied
	select {
	case err := <-f.sent:
		return err
	case <-s.done:
		return s.err
	case <-timeout:
		return ErrTimeout
	case <-deadline:
		return ErrTimeout
	case <-closed:
		return io.ErrClosedPipe
	}
}

func (s *Session) keepalive() {
	ping := time.NewTicker(s.config.KeepAliveInterval)
	defer ping.Stop()
	check := time.NewTicker(s.config.KeepAliveTimeout)
	defer check.Stop()
	for {
		select {
		case <-ping.C:
			_ = s.write(s.control, cmdNop, 0, nil, ping.C, nil, nil)
		case <-check.C:
			// a full receive buffer is our silence, not the peer's
			if !s.heard.Swap(false) && s.budget.Load() > 0 {
				_ = s.fail(ErrTimeout)
				return
			}
		case <-s.done:
			return
		}
	}
}
