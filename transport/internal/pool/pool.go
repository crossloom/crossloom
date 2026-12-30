// package pool shares a few connections between many streams. one handshake
// runs at a time, and everyone waiting for a connection waits for that one
package pool

import (
	"context"
	"errors"
	"net"
	"slices"
	"sync"
	"time"

	"github.com/crossloom/crossloom/pkg/crossloom"
)

// ErrRetired is returned by Conn.Open when the connection takes no new
// streams. the pool then uses another one and closes this one after its last
// stream
var ErrRetired = errors.New("connection takes no new streams")

type Conn interface {
	Open(context.Context) (Stream, error)
	Done() <-chan struct{} // closed when the connection is dead
	Close() error
}

type Stream interface {
	net.Conn
	CloseWrite() error
}

type Settings struct {
	Connections      int                `json:"connections"`
	Handshakes       *Limit             `json:"handshakes"`
	HandshakeTimeout crossloom.Duration `json:"handshake_timeout"`
	RetryPause       crossloom.Duration `json:"retry_pause"`
}

type Limit struct {
	Count int                `json:"count"`
	Per   crossloom.Duration `json:"per"`
}

func (s *Settings) Check() error {
	if s.Connections < 1 {
		return errors.New("connections must be at least 1")
	}
	if l := s.Handshakes; l != nil && (l.Count < 1 || l.Per == 0) {
		return errors.New("handshakes needs count and per")
	}
	return nil
}

type Pool struct {
	settings Settings
	dial     func(context.Context) (Conn, error)
	ctx      context.Context
	cancel   context.CancelFunc

	mu      sync.Mutex
	conns   []*conn
	attempt *attempt    // the handshake in progress
	started []time.Time // the last Handshakes.Count handshakes
	failed  time.Time   // the last handshake, zero if it succeeded
}

type attempt struct {
	done chan struct{}
	err  error
}

type conn struct {
	Conn
	streams int
	retired bool
}

func New(s Settings, dial func(context.Context) (Conn, error)) *Pool {
	p := &Pool{settings: s, dial: dial}
	p.ctx, p.cancel = context.WithCancel(context.Background())
	return p
}

// Dial opens a stream on the least busy connection
func (p *Pool) Dial(ctx context.Context) (net.Conn, error) {
	return p.Do(ctx, func(c Conn) (Stream, error) { return c.Open(ctx) })
}

// Do is Dial with another way to open the stream
func (p *Pool) Do(ctx context.Context, open func(Conn) (Stream, error)) (Stream, error) {
	for {
		c, a, err := p.pick()
		if err != nil {
			return nil, err
		}
		if c != nil {
			s, err := open(c.Conn)
			if err == nil {
				return &stream{Stream: s, release: sync.OnceFunc(func() { p.release(c, false) })}, nil
			}
			p.release(c, errors.Is(err, ErrRetired))
			if errors.Is(err, ErrRetired) {
				continue
			}
			return nil, err
		}
		select {
		case <-a.done:
			if a.err != nil {
				return nil, a.err
			}
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

// Close lets the open streams finish
func (p *Pool) Close() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.cancel()
	for _, c := range p.conns {
		p.retire(c)
	}
	p.conns = nil
	return nil
}

// a connection to open a stream on, or the handshake to wait for. a busy pool
// grows in the background
func (p *Pool) pick() (*conn, *attempt, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.ctx.Err() != nil {
		return nil, nil, net.ErrClosed
	}
	p.conns = slices.DeleteFunc(p.conns, func(c *conn) bool {
		select {
		case <-c.Done():
			p.retire(c) // its streams may have something to read yet
			return true
		default:
			return false
		}
	})
	var best *conn
	for _, c := range p.conns {
		if best == nil || c.streams < best.streams {
			best = c
		}
	}
	if p.attempt == nil && len(p.conns) < p.settings.Connections && (best == nil || best.streams > 0) {
		p.attempt = &attempt{done: make(chan struct{})}
		go p.handshake(p.attempt, p.wait())
	}
	if best != nil {
		best.streams++
	}
	return best, p.attempt, nil
}

// how long the next handshake has to wait
func (p *Pool) wait() time.Duration {
	var at time.Time
	if !p.failed.IsZero() {
		at = p.failed.Add(time.Duration(p.settings.RetryPause))
	}
	if l := p.settings.Handshakes; l != nil && len(p.started) == l.Count {
		if t := p.started[0].Add(time.Duration(l.Per)); t.After(at) {
			at = t
		}
	}
	return time.Until(at)
}

func (p *Pool) handshake(a *attempt, wait time.Duration) {
	var c Conn
	err := sleep(p.ctx, wait)
	if err == nil {
		if l := p.settings.Handshakes; l != nil {
			p.mu.Lock()
			if len(p.started) == l.Count {
				p.started = p.started[1:]
			}
			p.started = append(p.started, time.Now())
			p.mu.Unlock()
		}
		ctx, cancel := p.ctx, context.CancelFunc(func() {})
		if t := p.settings.HandshakeTimeout; t > 0 {
			ctx, cancel = context.WithTimeout(ctx, time.Duration(t))
		}
		c, err = p.dial(ctx)
		cancel()
	}

	p.mu.Lock()
	defer p.mu.Unlock()
	p.attempt = nil
	p.failed = time.Time{}
	switch {
	case p.ctx.Err() != nil:
		if err == nil {
			c.Close()
		}
		err = net.ErrClosed
	case err != nil:
		p.failed = time.Now()
	default:
		p.conns = append(p.conns, &conn{Conn: c})
	}
	a.err = err
	close(a.done)
}

func (p *Pool) release(c *conn, retire bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	c.streams--
	if retire {
		p.conns = slices.DeleteFunc(p.conns, func(o *conn) bool { return o == c })
	}
	if retire || c.retired {
		p.retire(c)
	}
}

func (p *Pool) retire(c *conn) {
	c.retired = true
	if c.streams == 0 {
		go c.Close()
	}
}

func sleep(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

type stream struct {
	Stream
	release func()
}

func (s *stream) Close() error {
	defer s.release()
	return s.Stream.Close()
}
