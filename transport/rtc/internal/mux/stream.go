package mux

import (
	"encoding/binary"
	"io"
	"net"
	"sync"
	"time"
)

type Stream struct {
	s  *Session
	id uint32

	readable, writable chan struct{}
	readBy, writeBy    deadline

	mu       sync.Mutex
	unread   [][]byte
	fin      bool // the peer sends no more
	finSent  bool
	closed   bool
	gone     bool   // not in the session any more
	taken    uint32 // bytes read, wraps
	untold   uint32 // of them the peer does not know about
	sent     uint32 // bytes written, wraps
	accepted uint32 // of them the peer has read
	window   uint32
	done     chan struct{} // closed with closed
	stopped  chan struct{} // closed with finSent
}

func newStream(s *Session, id uint32) *Stream {
	st := &Stream{
		s: s, id: id, window: firstWindow,
		readable: make(chan struct{}, 1), writable: make(chan struct{}, 1),
		done: make(chan struct{}), stopped: make(chan struct{}),
	}
	st.readBy.passed, st.writeBy.passed = make(chan struct{}), make(chan struct{})
	return st
}

func (st *Stream) ID() uint32 { return st.id }

func (st *Stream) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	for {
		st.mu.Lock()
		if st.closed {
			st.mu.Unlock()
			return 0, io.ErrClosedPipe
		}
		if len(st.unread) > 0 {
			n := st.take(p)
			tell := uint32(0)
			if st.untold >= uint32(st.s.config.MaxStreamBuffer/2) || st.taken == uint32(n) {
				tell, st.untold = st.taken, 0
			}
			fin := st.fin
			st.mu.Unlock()
			st.s.release(n)
			if tell != 0 && !fin {
				st.tellWindow(tell)
			}
			return n, nil
		}
		fin := st.fin
		st.mu.Unlock()
		if fin {
			return 0, io.EOF
		}
		select {
		case <-st.readable:
		case <-st.done:
		case <-st.readBy.wait():
			return 0, ErrTimeout
		case <-st.s.done:
			// what came before the end is still read
			st.mu.Lock()
			left := len(st.unread) > 0 || st.fin
			st.mu.Unlock()
			if !left {
				return 0, st.s.err
			}
		}
	}
}

func (st *Stream) take(p []byte) int {
	n := 0
	for n < len(p) && len(st.unread) > 0 {
		k := copy(p[n:], st.unread[0])
		n += k
		if st.unread[0] = st.unread[0][k:]; len(st.unread[0]) == 0 {
			st.unread[0] = nil
			st.unread = st.unread[1:]
		}
	}
	st.taken += uint32(n)
	st.untold += uint32(n)
	return n
}

// an error is of the session, and the next read finds it
func (st *Stream) tellWindow(taken uint32) {
	var w [windowSize]byte
	binary.LittleEndian.PutUint32(w[:], taken)
	binary.LittleEndian.PutUint32(w[4:], uint32(st.s.config.MaxStreamBuffer))
	_ = st.s.write(st.s.control, cmdWindow, st.id, w[:], nil, st.readBy.wait(), st.done)
}

func (st *Stream) Write(p []byte) (int, error) {
	n := 0
	for len(p) > 0 {
		k, err := st.reserve(min(len(p), st.s.config.MaxFrameSize))
		if err != nil {
			return n, err
		}
		if err := st.s.write(st.s.data, cmdData, st.id, p[:k], nil, st.writeBy.wait(), st.done); err != nil {
			return n, err
		}
		n += k
		p = p[k:]
	}
	return n, nil
}

// waits until the window has room for 1 to n bytes and takes it
func (st *Stream) reserve(n int) (int, error) {
	for {
		st.mu.Lock()
		if st.finSent {
			st.mu.Unlock()
			return 0, io.ErrClosedPipe
		}
		ahead := int32(st.sent - st.accepted)
		if ahead < 0 {
			st.mu.Unlock()
			return 0, ErrProtocol
		}
		if room := int64(st.window) - int64(ahead); room > 0 {
			n = int(min(int64(n), room))
			st.sent += uint32(n)
			st.mu.Unlock()
			return n, nil
		}
		st.mu.Unlock()
		select {
		case <-st.writable:
		case <-st.stopped:
		case <-st.writeBy.wait():
			return 0, ErrTimeout
		case <-st.s.done:
			return 0, st.s.err
		}
	}
}

func (st *Stream) CloseWrite() error {
	st.mu.Lock()
	if st.finSent {
		st.mu.Unlock()
		return io.ErrClosedPipe
	}
	st.finSent = true
	close(st.stopped)
	st.mu.Unlock()
	st.s.fin(st.id)
	st.retire()
	return nil
}

func (st *Stream) Close() error {
	st.mu.Lock()
	if st.closed {
		st.mu.Unlock()
		return io.ErrClosedPipe
	}
	st.closed = true
	close(st.done)
	fin := !st.finSent
	if fin {
		st.finSent = true
		close(st.stopped)
	}
	n := 0
	for _, p := range st.unread {
		n += len(p)
	}
	st.unread = nil
	st.mu.Unlock()
	st.s.release(n)

	if fin {
		st.s.fin(st.id)
	}
	st.retire()
	return nil
}

// the session forgets a stream that nothing more is sent or received on
func (st *Stream) retire() {
	st.mu.Lock()
	over := !st.gone && st.finSent && (st.fin || st.closed)
	st.gone = st.gone || over
	st.mu.Unlock()
	if over {
		st.s.forget(st.id)
	}
}

func (st *Stream) push(p []byte) bool {
	st.mu.Lock()
	defer st.mu.Unlock()
	if st.closed || st.fin {
		return false
	}
	st.unread = append(st.unread, p)
	wake(st.readable)
	return true
}

func (st *Stream) gotFin() {
	st.mu.Lock()
	st.fin = true
	st.mu.Unlock()
	wake(st.readable)
	st.retire()
}

func (st *Stream) gotWindow(accepted, window uint32) {
	st.mu.Lock()
	st.accepted, st.window = accepted, window
	st.mu.Unlock()
	wake(st.writable)
}

func (st *Stream) SetDeadline(t time.Time) error {
	st.readBy.set(t)
	st.writeBy.set(t)
	return nil
}

func (st *Stream) SetReadDeadline(t time.Time) error {
	st.readBy.set(t)
	return nil
}

func (st *Stream) SetWriteDeadline(t time.Time) error {
	st.writeBy.set(t)
	return nil
}

func (st *Stream) LocalAddr() net.Addr { return addr{} }

func (st *Stream) RemoteAddr() net.Addr { return addr{} }

type addr struct{}

func (addr) Network() string { return "rtc" }

func (addr) String() string { return "rtc" }

// like the one of net.Pipe: the channel is closed when the time comes
type deadline struct {
	mu     sync.Mutex
	timer  *time.Timer
	passed chan struct{}
}

func (d *deadline) wait() <-chan struct{} {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.passed
}

func (d *deadline) set(t time.Time) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.timer != nil && !d.timer.Stop() {
		<-d.passed // the timer has closed it or is about to
	}
	d.timer = nil
	select {
	case <-d.passed:
		d.passed = make(chan struct{})
	default:
	}
	if t.IsZero() {
		return
	}
	passed := d.passed
	if left := time.Until(t); left > 0 {
		d.timer = time.AfterFunc(left, func() { close(passed) })
	} else {
		close(passed)
	}
}
