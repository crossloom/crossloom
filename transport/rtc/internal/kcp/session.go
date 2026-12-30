package kcp

import (
	"io"
	"sync"
	"time"
)

const outbox = 2048

type PacketConn interface {
	ReadPacket(p []byte) (int, error)
	WritePacket(p []byte) error
}

type Config struct {
	Conv uint32
	MTU  int
	// milliseconds between flushes, and the least added to the round trip
	// before a segment is sent again
	Interval int
	// segments; what is written and not acked, and what is received and not
	// read
	SendWindow, ReceiveWindow int
}

type Session struct {
	conn PacketConn
	out  chan []byte
	free sync.Pool

	readable, writable chan struct{}

	mu  sync.Mutex
	k   state
	err error

	done chan struct{}
	once sync.Once
}

func New(conn PacketConn, c Config) *Session {
	s := &Session{
		conn: conn, out: make(chan []byte, outbox),
		readable: make(chan struct{}, 1), writable: make(chan struct{}, 1),
		done: make(chan struct{}),
	}
	s.k = state{
		conv: c.Conv, mtu: c.MTU, interval: uint32(c.Interval), output: s.output,
		sendWindow: uint32(c.SendWindow), recvWindow: uint32(c.ReceiveWindow), peerWindow: DefaultWindow,
		early: make(map[uint32][]byte), rto: firstRTO, buf: make([]byte, 0, c.MTU),
	}
	go s.readLoop()
	go s.writeLoop()
	go s.clock()
	return s
}

func wake(c chan struct{}) {
	select {
	case c <- struct{}{}:
	default:
	}
}

// under the lock, so it must not wait: a full outbox loses the packet
func (s *Session) output(p []byte) {
	b, _ := s.free.Get().(*[]byte)
	if b == nil {
		b = new([]byte)
	}
	*b = append((*b)[:0], p...)
	select {
	case s.out <- *b:
	default:
		s.free.Put(b)
	}
}

func (s *Session) writeLoop() {
	for {
		select {
		case p := <-s.out:
			if err := s.conn.WritePacket(p); err != nil {
				s.fail(err)
				return
			}
			s.free.Put(&p)
		case <-s.done:
			return
		}
	}
}

func (s *Session) readLoop() {
	p := make([]byte, 64<<10)
	for {
		n, err := s.conn.ReadPacket(p)
		if err != nil {
			s.fail(err)
			return
		}
		s.mu.Lock()
		s.k.input(p[:n])
		s.wake()
		s.mu.Unlock()
	}
}

func (s *Session) wake() {
	if len(s.k.ready) > 0 {
		wake(s.readable)
	}
	if s.k.waiting() < int(s.k.sendWindow) {
		wake(s.writable)
	}
}

func (s *Session) clock() {
	t := time.NewTimer(0)
	defer t.Stop()
	for {
		select {
		case <-t.C:
		case <-s.done:
			return
		}
		s.mu.Lock()
		again := s.k.flush(true)
		s.wake()
		s.mu.Unlock()
		t.Reset(time.Duration(again) * time.Millisecond)
	}
}

func (s *Session) fail(err error) {
	s.once.Do(func() {
		s.mu.Lock()
		s.err = err
		s.mu.Unlock()
		close(s.done)
	})
}

func (s *Session) Close() error {
	s.fail(io.ErrClosedPipe)
	return nil
}

func (s *Session) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	for {
		s.mu.Lock()
		n := s.k.recv(p)
		s.mu.Unlock()
		if n > 0 {
			return n, nil
		}
		select {
		case <-s.readable:
		case <-s.done:
			return 0, s.err
		}
	}
}

// takes all of p as soon as the window has any room
func (s *Session) Write(p []byte) (int, error) {
	for {
		s.mu.Lock()
		if s.err != nil {
			s.mu.Unlock()
			return 0, s.err
		}
		if s.k.waiting() < int(s.k.sendWindow) {
			s.k.send(p)
			s.k.flush(true)
			s.mu.Unlock()
			return len(p), nil
		}
		s.mu.Unlock()
		select {
		case <-s.writable:
		case <-s.done:
			return 0, s.err
		}
	}
}

func (s *Session) SetWindows(send, receive int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if send > 0 {
		s.k.sendWindow = uint32(send)
	}
	if receive > 0 {
		s.k.recvWindow = uint32(receive)
	}
}

func (s *Session) RoundTrip() time.Duration {
	s.mu.Lock()
	defer s.mu.Unlock()
	return time.Duration(s.k.srtt) * time.Millisecond
}
