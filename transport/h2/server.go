package h2

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/crossloom/crossloom/pkg/crossloom"
	"github.com/crossloom/crossloom/transport/internal/shape"
	"github.com/crossloom/maquiladora/pkg/maquiladora"
)

type serverSettings struct {
	Path         string         `json:"path"`
	Requests     crossloom.Spec `json:"requests"`
	SourceHeader string         `json:"source_header"`
	Web          crossloom.Spec `json:"web"`
	Shape        crossloom.Spec `json:"shape"`
}

type listener struct {
	path    string
	source  string    // header
	whole   *Message  // a request is a stream
	split   *sessions // or it takes many
	shape   *shape.Shape
	web     web
	ln      net.Listener
	http    *http.Server
	streams chan net.Conn
	closed  chan struct{}
	once    sync.Once
}

// what passes requests to us
type web interface {
	// opens the socket
	listen() (net.Listener, error)
	// runs until close
	start() error
	close() error
	// whether requests go on without it
	outlives() bool
}

func newListener(raw json.RawMessage) (crossloom.Listener, error) {
	var s serverSettings
	if err := crossloom.DecodeSettings(raw, &s); err != nil {
		return nil, err
	}
	if !strings.HasPrefix(s.Path, "/") || s.Path == "/" {
		return nil, errors.New("h2: path must be /something")
	}
	l := &listener{path: s.Path, source: s.SourceHeader, streams: make(chan net.Conn), closed: make(chan struct{})}
	var err error
	var split *split
	if l.whole, split, err = parseRequests(s.Requests, s.Path); err != nil {
		return nil, fmt.Errorf("h2: requests: %w", err)
	}
	if split != nil {
		l.split = newSessions(split, l)
	}
	if l.shape, err = shape.New(s.Shape); err != nil {
		return nil, fmt.Errorf("h2: %w", err)
	}
	if s.Web.Type == "none" {
		l.web, err = newSocket(s.Web.Settings)
	} else {
		l.web, err = newServer(s.Web.Type, s.Path, s.Web.Settings)
	}
	if err != nil {
		return nil, fmt.Errorf("h2: web %s: %w", s.Web.Type, err)
	}
	p := new(http.Protocols)
	p.SetUnencryptedHTTP2(true)
	p.SetHTTP1(split != nil)
	l.http = &http.Server{
		Handler: l, Protocols: p,
		// some web servers put all requests on one connection
		HTTP2: &http.HTTP2Config{
			MaxConcurrentStreams:          1 << 20,
			MaxReadFrameSize:              1 << 20,
			MaxReceiveBufferPerStream:     4 << 20,
			MaxReceiveBufferPerConnection: 1 << 30,
		},
		ErrorLog: slog.NewLogLogger(slog.Default().Handler(), slog.LevelDebug),
	}
	return l, nil
}

func (l *listener) Listen() error {
	ln, err := l.web.listen()
	if err != nil {
		return err
	}
	l.ln = ln
	go func() { _ = l.http.Serve(ln) }()
	if err := l.web.start(); err != nil {
		l.Close()
		return err
	}
	return nil
}

func (l *listener) Accept() (net.Conn, error) {
	select {
	case c := <-l.streams:
		return l.shape.Server(c, nil)
	case <-l.closed:
		return nil, net.ErrClosed
	}
}

func (l *listener) Close() error {
	if l.ln == nil {
		return nil
	}
	var err error
	l.once.Do(func() {
		close(l.closed)
		if l.split != nil {
			l.split.close()
		}
		if l.web.outlives() {
			go func() { _ = l.http.Shutdown(context.Background()) }()
			err = l.web.close()
			return
		}
		err = errors.Join(l.web.close(), l.http.Close())
	})
	return err
}

func (l *listener) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if l.split != nil {
		l.split.ServeHTTP(w, r)
		return
	}
	if _, ok := l.whole.read(l.path, r); !ok {
		http.NotFound(w, r)
		return
	}
	rc := http.NewResponseController(w)
	l.whole.respond(w.Header())
	w.WriteHeader(http.StatusOK)
	if rc.Flush() != nil {
		return
	}
	s := &stream{r: r, w: w, rc: rc, remote: l.remote(r), done: make(chan struct{})}
	select {
	case l.streams <- s:
	case <-l.closed:
		return
	case <-r.Context().Done():
		return
	}
	select {
	case <-s.done:
	case <-r.Context().Done():
		s.Close()
	}
	// the response must not be used after this returns
	if !s.wmu.TryLock() {
		_ = rc.SetWriteDeadline(time.Unix(1, 0))
		s.wmu.Lock()
	}
	s.over = true
	s.wmu.Unlock()
}

// the client, as told by the web server or the cdn
func (l *listener) remote(r *http.Request) net.Addr {
	f := r.Header.Get("X-Forwarded-For")
	if l.source != "" {
		f = r.Header.Get(l.source)
	}
	if ip := net.ParseIP(strings.TrimSpace(f[strings.LastIndexByte(f, ',')+1:])); ip != nil {
		return &net.TCPAddr{IP: ip}
	}
	if a, err := net.ResolveTCPAddr("tcp", r.RemoteAddr); err == nil && r.RemoteAddr != "" {
		return a
	}
	return &net.TCPAddr{}
}

// http has no way to end the response and go on reading the request, so there
// is no CloseWrite
type stream struct {
	r      *http.Request
	w      http.ResponseWriter
	rc     *http.ResponseController
	remote net.Addr
	done   chan struct{}
	once   sync.Once

	wmu  sync.Mutex
	over bool
}

func (s *stream) Read(p []byte) (int, error) {
	n, err := s.r.Body.Read(p)
	if errors.Is(err, http.ErrBodyReadAfterClose) {
		err = net.ErrClosed
	}
	return n, err
}

func (s *stream) Write(p []byte) (int, error) {
	s.wmu.Lock()
	defer s.wmu.Unlock()
	if s.over {
		return 0, net.ErrClosed
	}
	n, err := s.w.Write(p)
	if err == nil {
		err = s.rc.Flush()
	}
	return n, err
}

func (s *stream) Close() error {
	s.once.Do(func() { close(s.done) })
	return nil
}

func (s *stream) LocalAddr() net.Addr                { return &net.TCPAddr{} }
func (s *stream) RemoteAddr() net.Addr               { return s.remote }
func (s *stream) SetReadDeadline(t time.Time) error  { return s.rc.SetReadDeadline(t) }
func (s *stream) SetWriteDeadline(t time.Time) error { return s.rc.SetWriteDeadline(t) }
func (s *stream) SetDeadline(t time.Time) error {
	return errors.Join(s.rc.SetReadDeadline(t), s.rc.SetWriteDeadline(t))
}

// a web server that is not ours
type socket struct {
	Address string `json:"listen"`
	User    string `json:"user"`
}

func newSocket(raw json.RawMessage) (web, error) {
	s := &socket{}
	if err := crossloom.DecodeSettings(raw, s); err != nil {
		return nil, err
	}
	if !filepath.IsAbs(s.Address) {
		if _, _, err := net.SplitHostPort(s.Address); err != nil {
			return nil, errors.New("listen must be /path or host:port")
		}
		if s.User != "" {
			return nil, errors.New("user is for a unix socket")
		}
	}
	return s, nil
}

func (s *socket) listen() (net.Listener, error) {
	if filepath.IsAbs(s.Address) {
		return maquiladora.Listen(s.Address, s.User)
	}
	return net.Listen("tcp", s.Address)
}

func (s *socket) start() error   { return nil }
func (s *socket) close() error   { return nil }
func (s *socket) outlives() bool { return true }
