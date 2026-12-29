// streams are forwarded ports (direct-tcpip) of an ssh connection. on the wire
// it is ssh(1) connected to sshd(8), see Config.OpenSSH in crossloom/crypto
package ssh

import (
	"net"
	"sync"
	"time"

	"golang.org/x/net/ipv4"
	"golang.org/x/net/ipv6"

	"github.com/crossloom/crossloom/pkg/crossloom"
	"github.com/crossloom/crypto/ssh"
)

func init() {
	crossloom.RegisterTransport("ssh", crossloom.TransportFactories{Dialer: newDialer, Listener: newListener})
}

const directTCPIP = "direct-tcpip"

// rfc 4254 7.2
type directTCPIPMsg struct {
	Host       string
	Port       uint32
	OriginHost string
	OriginPort uint32
}

// a stream has a channel of its own
type stream struct {
	ssh.Channel
	conn  ssh.ConnMetadata
	close func() error
}

type deadliner interface {
	SetDeadline(time.Time) error
	SetReadDeadline(time.Time) error
	SetWriteDeadline(time.Time) error
}

func newStream(ch ssh.Channel, conn ssh.ConnMetadata, l *link) *stream {
	l.add(1)
	s := &stream{Channel: ch, conn: conn}
	s.close = sync.OnceValue(func() error {
		// the channel is closed when the other side agrees; do not
		// wait for that
		_ = s.SetDeadline(time.Unix(1, 0))
		err := ch.Close()
		l.add(-1)
		return err
	})
	return s
}

func (s *stream) Close() error                      { return s.close() }
func (s *stream) LocalAddr() net.Addr               { return s.conn.LocalAddr() }
func (s *stream) RemoteAddr() net.Addr              { return s.conn.RemoteAddr() }
func (s *stream) SetDeadline(t time.Time) error     { return s.Channel.(deadliner).SetDeadline(t) }
func (s *stream) SetReadDeadline(t time.Time) error { return s.Channel.(deadliner).SetReadDeadline(t) }
func (s *stream) SetWriteDeadline(t time.Time) error {
	return s.Channel.(deadliner).SetWriteDeadline(t)
}

// ip type of service like openssh: ef, and 0 while ports are forwarded
type link struct {
	conn net.Conn

	mu      sync.Mutex
	streams int
	idle    func() // called without streams, may be nil
}

const (
	tosInteractive = 0xb8
	tosBulk        = 0
)

func newLink(c net.Conn) *link {
	if t, ok := c.(*net.TCPConn); ok {
		// on, with the intervals of the system
		_ = t.SetKeepAlive(true)
	}
	setTOS(c, tosInteractive)
	return &link{conn: c}
}

func (l *link) add(n int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.streams += n
	switch {
	case l.streams == 0:
		setTOS(l.conn, tosInteractive)
		if l.idle != nil {
			l.idle()
		}
	case l.streams == 1 && n == 1:
		setTOS(l.conn, tosBulk)
	}
}

func (l *link) whenIdle(f func()) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.idle = f
	if l.streams == 0 {
		f()
	}
}

func setTOS(c net.Conn, tos int) {
	if a, ok := c.RemoteAddr().(*net.TCPAddr); ok && a.IP.To4() == nil {
		_ = ipv6.NewConn(c).SetTrafficClass(tos)
		return
	}
	_ = ipv4.NewConn(c).SetTOS(tos)
}

// closes a connection that leaves a request unanswered for the interval
func keepalive(c ssh.Conn, every time.Duration, done <-chan struct{}) {
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-t.C:
		case <-done:
			return
		}
		answered := make(chan struct{})
		go func() {
			defer close(answered)
			_, _, _ = c.SendRequest("keepalive@openssh.com", true, nil)
		}()
		select {
		case <-answered:
		case <-t.C:
			c.Close()
			return
		case <-done:
			return
		}
	}
}
