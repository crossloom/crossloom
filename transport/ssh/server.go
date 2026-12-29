package ssh

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"net"
	"os"
	"sync"
	"time"

	"github.com/crossloom/crossloom/pkg/crossloom"
	"github.com/crossloom/crossloom/transport/internal/shape"
	"github.com/crossloom/crypto/ssh"
)

type serverSettings struct {
	Server crossloom.Spec `json:"server"`
	Shape  crossloom.Spec `json:"shape"`
}

type listener struct {
	crossloom.Listener
	shape *shape.Shape
}

func (l *listener) Accept() (net.Conn, error) { return l.shape.Server(l.Listener.Accept()) }

func newListener(raw json.RawMessage) (crossloom.Listener, error) {
	var s serverSettings
	if err := crossloom.DecodeSettings(raw, &s); err != nil {
		return nil, err
	}
	var l interface {
		crossloom.Listener
		init(json.RawMessage) error
	}
	switch s.Server.Type {
	case "builtin":
		l = &builtin{}
	case "sshd":
		l = &sshd{}
	default:
		return nil, errors.New("ssh: server must be builtin or sshd")
	}
	if err := l.init(s.Server.Settings); err != nil {
		return nil, fmt.Errorf("ssh: %s: %w", s.Server.Type, err)
	}
	sh, err := shape.New(s.Shape)
	if err != nil {
		return nil, fmt.Errorf("ssh: %w", err)
	}
	return &listener{l, sh}, nil
}

// sshd(8) forwards streams to a port of ours
type sshd struct {
	Address string `json:"listen"`
	ln      net.Listener
}

func (l *sshd) init(raw json.RawMessage) error {
	if err := crossloom.DecodeSettings(raw, l); err != nil {
		return err
	}
	if _, _, err := net.SplitHostPort(l.Address); err != nil {
		return errors.New("listen must be host:port")
	}
	return nil
}

func (l *sshd) Listen() (err error) {
	l.ln, err = net.Listen("tcp", l.Address)
	return err
}

func (l *sshd) Accept() (net.Conn, error) { return l.ln.Accept() }

func (l *sshd) Close() error {
	if l.ln == nil {
		return nil
	}
	return l.ln.Close()
}

type builtinSettings struct {
	Address  string   `json:"listen"`
	HostKeys []string `json:"host_keys"`
	User     string   `json:"user"`
	// read at every login
	AuthorizedKeys string `json:"authorized_keys"`
	// the only address clients may forward to; nothing listens there
	Target           string             `json:"target"`
	Window           uint32             `json:"window"`
	HandshakeTimeout crossloom.Duration `json:"handshake_timeout"`
	Keepalive        crossloom.Duration `json:"keepalive"`
}

type builtin struct {
	builtinSettings
	host    string
	port    uint32
	config  *ssh.ServerConfig
	ln      net.Listener
	streams chan net.Conn
	closed  chan struct{}

	mu    sync.Mutex
	conns map[*serverConn]struct{}
}

type serverConn struct {
	ssh.Conn
	link *link
}

func (l *builtin) init(raw json.RawMessage) error {
	if err := crossloom.DecodeSettings(raw, &l.builtinSettings); err != nil {
		return err
	}
	if _, _, err := net.SplitHostPort(l.Address); err != nil {
		return errors.New("listen must be host:port")
	}
	if l.User == "" || l.AuthorizedKeys == "" || len(l.HostKeys) == 0 {
		return errors.New("host_keys, user and authorized_keys are required")
	}
	if l.Window == 0 {
		return errors.New("window is required")
	}
	var err error
	if l.host, l.port, err = splitTarget(l.Target); err != nil {
		return err
	}
	if _, err := os.Stat(l.AuthorizedKeys); err != nil {
		return err
	}
	l.config = &ssh.ServerConfig{
		Config:            ssh.Config{OpenSSH: true, ChannelWindow: l.Window},
		PublicKeyCallback: l.authorize,
		// sshd offers these by default and pam takes its time to refuse
		PasswordCallback: func(ssh.ConnMetadata, []byte) (*ssh.Permissions, error) {
			return nil, refusePassword()
		},
		KeyboardInteractiveCallback: func(_ ssh.ConnMetadata, ask ssh.KeyboardInteractiveChallenge) (*ssh.Permissions, error) {
			if _, err := ask("", "", []string{"Password: "}, []bool{false}); err != nil {
				return nil, err
			}
			return nil, refusePassword()
		},
	}
	for _, f := range l.HostKeys {
		pem, err := os.ReadFile(f)
		if err != nil {
			return err
		}
		key, err := ssh.ParsePrivateKey(pem)
		if err != nil {
			return fmt.Errorf("%s: %w", f, err)
		}
		l.config.AddHostKey(key)
	}
	l.streams, l.closed = make(chan net.Conn), make(chan struct{})
	l.conns = map[*serverConn]struct{}{}
	return nil
}

var errDenied = errors.New("permission denied")

func refusePassword() error {
	time.Sleep(1500*time.Millisecond + rand.N(time.Second))
	return errDenied
}

func (l *builtin) authorize(m ssh.ConnMetadata, key ssh.PublicKey) (*ssh.Permissions, error) {
	if m.User() != l.User {
		return nil, errDenied
	}
	rest, err := os.ReadFile(l.AuthorizedKeys)
	if err != nil {
		return nil, err
	}
	for len(rest) > 0 {
		var k ssh.PublicKey
		if k, _, _, rest, err = ssh.ParseAuthorizedKey(rest); err != nil {
			break
		}
		if bytes.Equal(k.Marshal(), key.Marshal()) {
			return nil, nil
		}
	}
	return nil, errDenied
}

func (l *builtin) Listen() error {
	ln, err := (&net.ListenConfig{KeepAlive: -1}).Listen(context.Background(), "tcp", l.Address)
	if err != nil {
		return err
	}
	l.ln = ln
	go l.accept()
	return nil
}

func (l *builtin) accept() {
	for {
		c, err := l.ln.Accept()
		if errors.Is(err, net.ErrClosed) {
			return
		}
		if err != nil {
			time.Sleep(50 * time.Millisecond)
			continue
		}
		go l.serve(c)
	}
}

func (l *builtin) Accept() (net.Conn, error) {
	select {
	case c := <-l.streams:
		return c, nil
	case <-l.closed:
		return nil, net.ErrClosed
	}
}

// Close refuses new streams; a connection ends with its last one
func (l *builtin) Close() error {
	if l.ln == nil {
		return nil
	}
	err := l.ln.Close()
	l.mu.Lock()
	defer l.mu.Unlock()
	if !l.isClosed() {
		close(l.closed)
	}
	for c := range l.conns {
		c.link.whenIdle(func() { go c.Close() })
	}
	return err
}

func (l *builtin) isClosed() bool {
	select {
	case <-l.closed:
		return true
	default:
		return false
	}
}

func (l *builtin) serve(nc net.Conn) {
	defer nc.Close()
	if l.HandshakeTimeout > 0 {
		_ = nc.SetDeadline(time.Now().Add(time.Duration(l.HandshakeTimeout)))
	}
	c := &serverConn{link: newLink(nc)}
	conn, chans, reqs, err := ssh.NewServerConn(nc, l.config)
	if err != nil {
		return
	}
	_ = nc.SetDeadline(time.Time{})
	c.Conn = conn
	l.mu.Lock()
	if l.isClosed() {
		l.mu.Unlock()
		return
	}
	l.conns[c] = struct{}{}
	l.mu.Unlock()

	done := make(chan struct{})
	defer func() {
		close(done)
		l.mu.Lock()
		delete(l.conns, c)
		l.mu.Unlock()
	}()
	if l.Keepalive > 0 {
		go keepalive(conn, time.Duration(l.Keepalive), done)
	}
	go ssh.DiscardRequests(reqs)
	for ch := range chans {
		l.open(c, ch)
	}
}

func (l *builtin) open(c *serverConn, ch ssh.NewChannel) {
	var to directTCPIPMsg
	switch {
	case ch.ChannelType() != directTCPIP, ssh.Unmarshal(ch.ExtraData(), &to) != nil,
		to.Host != l.host, to.Port != l.port:
		_ = ch.Reject(ssh.Prohibited, "open failed")
		return
	case l.isClosed():
		_ = ch.Reject(ssh.ResourceShortage, "open failed")
		return
	}
	sc, reqs, err := ch.Accept()
	if err != nil {
		return
	}
	go ssh.DiscardRequests(reqs)
	s := newStream(sc, c.Conn, c.link)
	go func() {
		select {
		case l.streams <- s:
		case <-l.closed:
			s.Close()
		}
	}()
}
