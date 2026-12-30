package h2

import (
	"context"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"net/http"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

type sessions struct {
	*split
	l   *listener
	mu  sync.Mutex
	all map[string]*session
}

func newSessions(s *split, l *listener) *sessions {
	return &sessions{split: s, l: l, all: map[string]*session{}}
}

func (a *sessions) close() {
	a.mu.Lock()
	defer a.mu.Unlock()
	for _, s := range a.all {
		s.kill(net.ErrClosed)
	}
}

// the requests of one stream. it is forgotten when there was none for the
// session timeout, so that late ones do not begin it again
type session struct {
	pipes
	a      *sessions
	id     string
	remote net.Addr

	// under a.mu
	active int
	idle   *time.Timer

	upMu  sync.Mutex
	next  atomic.Uint64
	early map[uint64][]byte

	// held by the down request that is answered. another one takes it over
	downMu sync.Mutex
	takeMu sync.Mutex
	stop   func()
	sent   uint64
	kept   []byte // the last answer to a poll, before sent
}

func (a *sessions) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if vars, ok := a.Up.read(a.l.path, r); ok {
		seq, err := strconv.ParseUint(vars[varSeq], 10, 64)
		if s := a.enter(vars[varSession], r, seq < uint64(a.Up.Parallel)); s != nil && err == nil {
			defer a.leave(s)
			s.serveUp(w, r, seq, vars[varData])
			return
		}
	} else if vars, ok := a.Down.read(a.l.path, r); ok {
		offset, err := strconv.ParseUint(vars[varOffset], 10, 64)
		if s := a.enter(vars[varSession], r, offset == 0); s != nil && err == nil {
			defer a.leave(s)
			s.serveDown(w, r, offset)
			return
		}
	}
	http.NotFound(w, r)
}

func (a *sessions) enter(id string, r *http.Request, begins bool) *session {
	a.mu.Lock()
	defer a.mu.Unlock()
	s := a.all[id]
	if s == nil {
		if !begins {
			return nil
		}
		s = &session{
			pipes: pipes{newQueue(a.Up.Size * a.Up.Parallel), newQueue(max(queued, a.Down.pollSize()))},
			a:     a, id: id, remote: a.l.remote(r), early: map[uint64][]byte{},
		}
		s.idle = time.AfterFunc(time.Hour, func() { a.forget(s) })
		a.all[id] = s
		go func() {
			select {
			case a.l.streams <- s:
			case <-a.l.closed:
				s.kill(net.ErrClosed)
			}
		}()
	}
	s.active++
	s.idle.Stop()
	return s
}

func (m *downMessage) pollSize() int {
	if m.Answer == "poll" {
		return m.Size
	}
	return 0
}

func (a *sessions) leave(s *session) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if s.active--; s.active == 0 {
		s.idle.Reset(time.Duration(a.SessionTimeout))
	}
}

func (a *sessions) forget(s *session) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if s.active == 0 {
		delete(a.all, s.id)
		s.kill(errors.New("h2: no requests for the session timeout"))
	}
}

func (s *session) kill(err error) {
	s.in.kill(err)
	s.out.kill(err)
}

func (s *session) serveUp(w http.ResponseWriter, r *http.Request, seq uint64, data string) {
	limit := s.a.Up.Size + 1
	var body []byte
	var err error
	if data != "" {
		body, err = base64.RawURLEncoding.DecodeString(data)
	} else {
		body, err = io.ReadAll(io.LimitReader(r.Body, int64(limit)+1))
	}
	if err != nil || len(body) == 0 || len(body) > limit {
		http.Error(w, "", http.StatusBadRequest)
		return
	}
	if !s.put(seq, body) {
		http.Error(w, "", http.StatusBadRequest)
		return
	}
	// the answer lets the client send more, so those before it are first
	if s.in.room(r.Context(), func() bool { return s.next.Load() > seq }) != nil {
		return
	}
	s.a.Up.respond(w.Header())
	w.Header().Set("Content-Length", "0")
}

// put brings the requests in order. one that is here again is not taken
func (s *session) put(seq uint64, body []byte) bool {
	s.upMu.Lock()
	defer s.upMu.Unlock()
	next := s.next.Load()
	if seq < next {
		return true
	}
	if seq-next >= uint64(s.a.Up.Parallel) {
		return false
	}
	s.early[seq] = body
	for ; ; next++ {
		body, ok := s.early[next]
		if !ok {
			return true
		}
		delete(s.early, next)
		s.next.Store(next + 1)
		s.in.put(body[1:])
		if body[0] != flagData {
			s.in.finish(io.EOF)
		}
		if body[0] == flagClosed {
			s.out.kill(net.ErrClosed)
		}
	}
}

func (s *session) serveDown(w http.ResponseWriter, r *http.Request, offset uint64) {
	rc := http.NewResponseController(w)
	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()
	s.takeMu.Lock()
	if s.stop != nil {
		s.stop()
	}
	var mine sync.Mutex
	over := false
	s.stop = func() {
		cancel()
		mine.Lock()
		defer mine.Unlock()
		if !over {
			_ = rc.SetWriteDeadline(time.Unix(1, 0))
		}
	}
	s.takeMu.Unlock()
	defer func() {
		mine.Lock()
		over = true
		mine.Unlock()
	}()
	s.downMu.Lock()
	defer s.downMu.Unlock()
	if ctx.Err() != nil {
		return
	}
	if offset > s.sent || s.sent-offset > uint64(len(s.kept)) {
		http.Error(w, "", http.StatusGone)
		return
	}
	s.kept = s.kept[uint64(len(s.kept))-(s.sent-offset):]
	s.a.Down.respond(w.Header())
	if t := s.a.Down.Time; t > 0 {
		var stop context.CancelFunc
		ctx, stop = context.WithTimeout(ctx, time.Duration(t))
		defer stop()
	}
	if s.a.Down.Answer == "poll" {
		s.poll(ctx, w)
	} else {
		s.stream(ctx, w, rc)
	}
}

func (s *session) poll(ctx context.Context, w http.ResponseWriter) {
	var err error
	if len(s.kept) == 0 {
		var p []byte
		if p, err = s.out.take(ctx, s.a.Down.Size); len(p) > 0 {
			s.kept = p
			s.sent += uint64(len(p))
		}
	}
	var b []byte
	for p := s.kept; len(p) > 0; {
		n := min(len(p), maxFrame)
		b = append(binary.BigEndian.AppendUint16(b, uint16(n)), p[:n]...)
		p = p[n:]
	}
	if err != nil {
		b = append(b, last(err)...)
	}
	w.Header().Set("Content-Length", strconv.Itoa(len(b)))
	_, _ = w.Write(b)
}

func (s *session) stream(ctx context.Context, w http.ResponseWriter, rc *http.ResponseController) {
	w.WriteHeader(http.StatusOK)
	if rc.Flush() != nil {
		return
	}
	for left := s.a.Down.Size; ; {
		n := 32 << 10
		if s.a.Down.Size > 0 {
			if n = min(n, left); n == 0 {
				return
			}
		}
		p, err := s.out.take(ctx, n)
		if err != nil {
			_, _ = w.Write(last(err))
			return
		}
		if len(p) == 0 {
			return
		}
		left -= len(p)
		s.sent += uint64(len(p))
		if _, err := w.Write(append(binary.BigEndian.AppendUint16(nil, uint16(len(p))), p...)); err != nil {
			return
		}
		if rc.Flush() != nil {
			return
		}
	}
}

// the frame after everything
func last(err error) []byte {
	if err == io.EOF {
		return []byte{0, 0, flagEnd}
	}
	return []byte{0, 0, flagClosed}
}

func (s *session) CloseWrite() error {
	s.out.finish(io.EOF)
	return nil
}

// Close lets what was written be fetched
func (s *session) Close() error {
	s.in.kill(net.ErrClosed)
	s.out.finish(net.ErrClosed)
	return nil
}

func (s *session) LocalAddr() net.Addr  { return &net.TCPAddr{} }
func (s *session) RemoteAddr() net.Addr { return s.remote }
