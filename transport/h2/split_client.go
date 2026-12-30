package h2

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"time"
)

type splitDialer struct {
	*split
	up, down         Client
	upBase, downBase string
}

func (d *splitDialer) Close() error {
	err := d.up.Close()
	if d.down != d.up {
		err = errors.Join(err, d.down.Close())
	}
	return err
}

func (d *splitDialer) Dial(ctx context.Context) (net.Conn, error) {
	var id [16]byte
	_, _ = rand.Read(id[:])
	c := &splitConn{
		splitDialer: d, id: base64.RawURLEncoding.EncodeToString(id[:]),
		pipes: pipes{newQueue(queued), newQueue(d.Up.Size)}, closed: make(chan struct{}),
	}
	first, err := c.get(ctx, 0)
	if err != nil {
		return nil, err
	}
	c.addr = [2]net.Addr{first.LocalAddr(), first.RemoteAddr()}
	c.ctx, c.cancel = context.WithCancel(context.Background())
	go c.receive(first)
	go c.send()
	return c, nil
}

type splitConn struct {
	*splitDialer
	pipes
	id     string
	addr   [2]net.Addr
	ctx    context.Context // of the requests
	cancel context.CancelFunc
	closed chan struct{}
	once   sync.Once
}

func (c *splitConn) get(ctx context.Context, offset uint64) (Stream, error) {
	return c.down.Request(ctx, c.Down.request(c.downBase, map[string]string{
		varSession: c.id, varOffset: strconv.FormatUint(offset, 10),
	}, 0))
}

// the server or the network, but not somebody who refuses
func passing(err error) bool {
	var s StatusError
	if errors.As(err, new(EncodingError)) {
		return false
	}
	return !errors.As(err, &s) || !strings.HasPrefix(string(s), "4") || s == "408" || s == "425" || s == "429"
}

func (c *splitConn) wait(d time.Duration) bool {
	if d <= 0 {
		return c.ctx.Err() == nil
	}
	select {
	case <-time.After(d):
		return true
	case <-c.ctx.Done():
		return false
	}
}

// again tells whether to try once more after err. a request that was refused is
// no failure, unless the next one is too
func (c *splitConn) again(r *retry, err error, failed *int, refused *bool) bool {
	if errors.Is(err, ErrRefused) && !*refused {
		*refused = true
		return c.ctx.Err() == nil
	}
	*refused = false
	if *failed == r.Retries || !passing(err) || c.ctx.Err() != nil {
		return false
	}
	*failed++
	return c.wait(time.Duration(r.RetryPause))
}

func (c *splitConn) fail(err error) {
	c.in.kill(err)
	c.out.kill(err)
	c.cancel()
}

func (c *splitConn) receive(s Stream) {
	var offset uint64
	var err error
	failed, refused := 0, false
	for {
		if s == nil {
			s, err = c.get(c.ctx, offset)
		}
		if s != nil {
			before, over := offset, false
			over, err = c.answer(s, &offset)
			if s = nil; over {
				return
			}
			if offset > before || err == nil {
				failed, refused = 0, false
			}
		}
		if err != nil && !c.again(&c.Down.retry, err, &failed, &refused) {
			c.fail(fmt.Errorf("h2: down: %w", err))
			return
		}
	}
}

// answer reads one. over means there is nothing after it
func (c *splitConn) answer(s Stream, offset *uint64) (over bool, err error) {
	defer s.Close()
	defer context.AfterFunc(c.ctx, func() { s.Close() })()
	r := bufio.NewReaderSize(s, 32<<10)
	buf := make([]byte, 32<<10)
	for {
		var head [2]byte
		if _, err := io.ReadFull(r, head[:]); err != nil {
			if err == io.EOF {
				err = nil
			}
			return false, err
		}
		left := int(binary.BigEndian.Uint16(head[:]))
		if left == 0 {
			flag, err := r.ReadByte()
			if err != nil {
				return false, unexpected(err)
			}
			c.in.finish(io.EOF)
			if flag == flagClosed {
				c.out.kill(net.ErrClosed)
			}
			return true, nil
		}
		for left > 0 {
			n, err := r.Read(buf[:min(left, len(buf))])
			if n > 0 {
				if _, err := c.in.Write(buf[:n]); err != nil {
					return true, nil // closed by our side
				}
				left -= n
				*offset += uint64(n)
			}
			if err != nil {
				return false, unexpected(err)
			}
		}
	}
}

func unexpected(err error) error {
	if err == io.EOF {
		return io.ErrUnexpectedEOF
	}
	return err
}

// send makes the up requests until the stream is closed and all is sent
func (c *splitConn) send() {
	defer c.cancel()
	var all sync.WaitGroup
	defer all.Wait()
	slots := make(chan struct{}, c.Up.Parallel)
	seq, last := uint64(0), time.Time{}
	post := func(flag byte, p []byte) {
		n := seq
		seq++
		last = time.Now()
		all.Go(func() {
			defer func() { <-slots }()
			c.post(n, append([]byte{flag}, p...))
		})
	}
	for {
		select {
		case slots <- struct{}{}:
		case <-c.ctx.Done():
			return
		}
		// what is written meanwhile goes with it
		if !c.wait(time.Until(last.Add(time.Duration(c.Up.Pause)))) {
			return
		}
		p, err := c.out.take(c.ctx, c.Up.Size)
		if len(p) > 0 {
			post(flagData, p)
			continue
		}
		if err != io.EOF {
			return
		}
		select {
		case <-c.closed:
		default:
			post(flagEnd, nil)
			select {
			case <-c.closed:
			case <-c.ctx.Done():
				return
			}
			select {
			case slots <- struct{}{}:
			case <-c.ctx.Done():
				return
			}
		}
		if !c.in.ended() && c.out.killed() == nil {
			post(flagClosed, nil)
		}
		return
	}
}

func (c *splitConn) post(seq uint64, body []byte) {
	vars := map[string]string{varSession: c.id, varSeq: strconv.FormatUint(seq, 10)}
	length := int64(len(body))
	if c.Up.uses(varData) > 0 {
		vars[varData], length = base64.RawURLEncoding.EncodeToString(body), 0
	}
	failed, refused := 0, false
	for {
		err := c.try(c.Up.request(c.upBase, vars, length), body)
		if err == nil {
			return
		}
		if !c.again(&c.Up.retry, err, &failed, &refused) {
			c.fail(fmt.Errorf("h2: up: %w", err))
			return
		}
	}
}

func (c *splitConn) try(r *Request, body []byte) error {
	s, err := c.up.Request(c.ctx, r)
	if err != nil {
		return err
	}
	defer s.Close()
	defer context.AfterFunc(c.ctx, func() { s.Close() })()
	if r.Length > 0 {
		// an answer before the end of the body tells more
		if _, err = s.Write(body); err == nil {
			err = s.CloseWrite()
		}
	}
	if _, e := io.Copy(io.Discard, s); e != nil {
		return e
	}
	return err
}

func (c *splitConn) CloseWrite() error {
	c.out.finish(io.EOF)
	return nil
}

// Close lets what was written be sent
func (c *splitConn) Close() error {
	c.once.Do(func() {
		close(c.closed)
		c.in.kill(net.ErrClosed)
		c.out.finish(io.EOF)
		t := time.AfterFunc(time.Duration(c.SessionTimeout), c.cancel)
		context.AfterFunc(c.ctx, func() {
			t.Stop()
			c.out.kill(net.ErrClosed)
		})
	})
	return nil
}

func (c *splitConn) LocalAddr() net.Addr  { return c.addr[0] }
func (c *splitConn) RemoteAddr() net.Addr { return c.addr[1] }
