package ssh

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"net"
	"os"
	"strconv"
	"time"

	"github.com/crossloom/crossloom/pkg/crossloom"
	"github.com/crossloom/crossloom/transport/internal/pool"
	"github.com/crossloom/crossloom/transport/internal/shape"
	"github.com/crossloom/crypto/ssh"
)

type clientSettings struct {
	Address string `json:"address"`
	User    string `json:"user"`
	Key     string `json:"key"`
	KeyFile string `json:"key_file"`
	HostKey string `json:"host_key"`
	// what the server connects a stream to
	Target    string             `json:"target"`
	Window    uint32             `json:"window"`
	Keepalive crossloom.Duration `json:"keepalive"`
	Shape     crossloom.Spec     `json:"shape"`
	pool.Settings
}

type dialer struct {
	clientSettings
	host   string
	port   uint32
	config *ssh.ClientConfig
	pool   *pool.Pool
	shape  *shape.Shape
}

func newDialer(raw json.RawMessage) (crossloom.Dialer, error) {
	d := &dialer{}
	if err := d.init(raw); err != nil {
		return nil, fmt.Errorf("ssh: %w", err)
	}
	return d, nil
}

func (d *dialer) init(raw json.RawMessage) error {
	if err := crossloom.DecodeSettings(raw, &d.clientSettings); err != nil {
		return err
	}
	if _, _, err := net.SplitHostPort(d.Address); err != nil {
		return errors.New("address must be host:port")
	}
	if d.User == "" {
		return errors.New("user is required")
	}
	if d.Window == 0 {
		return errors.New("window is required")
	}
	if (d.Key == "") == (d.KeyFile == "") {
		return errors.New("one of key and key_file is required")
	}
	if err := d.Settings.Check(); err != nil {
		return err
	}
	var err error
	if d.shape, err = shape.New(d.Shape); err != nil {
		return err
	}
	if d.host, d.port, err = splitTarget(d.Target); err != nil {
		return err
	}
	pem := []byte(d.Key)
	if d.KeyFile != "" {
		if pem, err = os.ReadFile(d.KeyFile); err != nil {
			return err
		}
	}
	key, err := ssh.ParsePrivateKey(pem)
	if err != nil {
		return fmt.Errorf("key: %w", err)
	}
	hostKey, _, _, _, err := ssh.ParseAuthorizedKey([]byte(d.HostKey))
	if err != nil {
		return fmt.Errorf("host_key: %w", err)
	}
	d.config = &ssh.ClientConfig{
		Config:          ssh.Config{OpenSSH: true, ChannelWindow: d.Window},
		User:            d.User,
		Auth:            []ssh.AuthMethod{ssh.PublicKeys(key)},
		HostKeyCallback: ssh.FixedHostKey(hostKey),
	}
	d.pool = pool.New(d.Settings, d.connect)
	return nil
}

func splitTarget(s string) (string, uint32, error) {
	host, port, err := net.SplitHostPort(s)
	n, perr := strconv.ParseUint(port, 10, 16)
	if err != nil || perr != nil || host == "" || n == 0 {
		return "", 0, errors.New("target must be host:port")
	}
	return host, uint32(n), nil
}

func (d *dialer) Dial(ctx context.Context) (net.Conn, error) {
	return d.shape.Client(d.pool.Dial(ctx))
}

func (d *dialer) Close() error { return d.pool.Close() }

func (d *dialer) connect(ctx context.Context) (pool.Conn, error) {
	nc, err := (&net.Dialer{KeepAlive: -1}).DialContext(ctx, "tcp", d.Address)
	if err != nil {
		return nil, err
	}
	// ssh(1) turns nagle's algorithm off after authentication
	t := nc.(*net.TCPConn)
	_ = t.SetNoDelay(false)
	l := newLink(nc)

	stop := context.AfterFunc(ctx, func() { nc.Close() })
	conn, chans, reqs, err := ssh.NewClientConn(nc, d.Address, d.config)
	if !stop() {
		err = ctx.Err()
	}
	if err != nil {
		nc.Close()
		return nil, err
	}
	go ssh.DiscardRequests(reqs)
	go func() {
		for c := range chans {
			_ = c.Reject(ssh.Prohibited, "")
		}
	}()
	_, _, _ = conn.SendRequest("no-more-sessions@openssh.com", false, nil)
	_ = t.SetNoDelay(true)

	c := &clientConn{Conn: conn, d: d, link: l, done: make(chan struct{})}
	go func() {
		_ = conn.Wait()
		close(c.done)
	}()
	if d.Keepalive > 0 {
		go keepalive(conn, time.Duration(d.Keepalive), c.done)
	}
	return c, nil
}

type clientConn struct {
	ssh.Conn
	d    *dialer
	link *link
	done chan struct{}
}

func (c *clientConn) Done() <-chan struct{} { return c.done }

func (c *clientConn) Open(ctx context.Context) (pool.Stream, error) {
	type result struct {
		s   pool.Stream
		err error
	}
	opened := make(chan result, 1)
	go func() {
		s, err := c.open()
		opened <- result{s, err}
	}()
	select {
	case r := <-opened:
		return r.s, r.err
	case <-ctx.Done():
		go func() {
			if r := <-opened; r.err == nil {
				r.s.Close()
			}
		}()
		return nil, ctx.Err()
	}
}

func (c *clientConn) open() (pool.Stream, error) {
	ch, reqs, err := c.OpenChannel(directTCPIP, ssh.Marshal(&directTCPIPMsg{
		Host: c.d.host, Port: c.d.port,
		// the local program behind the forwarded port
		OriginHost: "127.0.0.1", OriginPort: 32768 + rand.Uint32N(28232),
	}))
	if err != nil {
		var refused *ssh.OpenChannelError
		if errors.As(err, &refused) && refused.Reason != ssh.ResourceShortage {
			return nil, fmt.Errorf("ssh: %s: %w", c.d.Target, err)
		}
		return nil, fmt.Errorf("ssh: %w: %w", pool.ErrRetired, err)
	}
	go ssh.DiscardRequests(reqs)
	return newStream(ch, c.Conn, c.link), nil
}
