package core

import (
	"context"
	"errors"
	"io"
	"net"
	"sync"
	"sync/atomic"

	"github.com/crossloom/crossloom/pkg/crossloom"
	"github.com/crossloom/crossloom/protocol"
)

var errClosing = errors.New("core is closing")

// handler is the crossloom.Handler given to one inbound.
type handler struct {
	c   *Core
	tag string
}

func reply(v any, err error) error {
	if r, ok := v.(crossloom.Replier); ok {
		return r.Reply(err)
	}
	return nil
}

// admit resolves the user and takes a connection slot from it. release
// must be called when admit returns a nil error.
func (h handler) admit(m *crossloom.Metadata) (*snapshot, *account, error) {
	m.Inbound, m.User = h.tag, ""
	s := h.c.live.Load()
	if m.Key == "" {
		return s, nil, nil
	}
	a, ok := s.keys[m.Key]
	m.Key = ""
	if !ok {
		return nil, nil, crossloom.ErrUnauthorized
	}
	m.User = a.limits.Load().Name
	if err := a.acquire(); err != nil {
		return nil, nil, err
	}
	return s, a, nil
}

// meter applies a user's limits to a connection's traffic.
type meter struct {
	c    *Core
	a    *account
	user string
}

func (m meter) take(ctx context.Context, n int, down bool) error {
	if m.a == nil {
		return nil
	}
	err := m.a.take(ctx, n, down)
	if errors.Is(err, ErrQuota) {
		m.c.CloseConnections(Filter{User: m.user})
	}
	return err
}

func (h handler) HandleTCP(ctx context.Context, in net.Conn, m *crossloom.Metadata) {
	defer in.Close()
	m.Network = crossloom.TCP
	s, a, err := h.admit(m)
	if a != nil {
		defer a.release()
	}
	var tag string
	if err == nil {
		var ok bool
		if tag, ok = route(s.rules, m); !ok {
			err = crossloom.ErrNoRoute
		}
	}
	if err != nil {
		h.c.reject(m, err)
		_ = reply(in, err)
		return
	}
	c, ctx := h.c.open(ctx, m)
	if c == nil {
		_ = reply(in, errClosing)
		return
	}
	l := c.leg(tag)
	out, err := s.outbounds[tag].inst.DialTCP(ctx, m)
	if err == nil {
		defer out.Close()
	}
	if rerr := reply(in, err); err == nil {
		err = rerr
	}
	if err == nil {
		err = relayTCP(ctx, in, out, l, meter{h.c, a, m.User})
	}
	h.c.finish(c, err)
}

var buffers = sync.Pool{New: func() any { return new([32 << 10]byte) }}

func relayTCP(ctx context.Context, in, out net.Conn, l *leg, mt meter) error {
	stop := context.AfterFunc(ctx, func() { in.Close(); out.Close() })
	defer stop()
	errs := make(chan error, 2)
	go func() { errs <- pipe(ctx, out, in, &l.up, mt, false) }()
	go func() { errs <- pipe(ctx, in, out, &l.down, mt, true) }()
	err := <-errs
	if err != nil {
		in.Close()
		out.Close()
	}
	err = errors.Join(err, <-errs)
	if ctx.Err() != nil {
		return ctx.Err()
	}
	return err
}

// pipe copies src to dst. At EOF it half-closes dst if dst supports it;
// otherwise dst stays open until the other direction ends.
func pipe(ctx context.Context, dst, src net.Conn, n *atomic.Uint64, mt meter, down bool) error {
	buf := buffers.Get().(*[32 << 10]byte)
	defer buffers.Put(buf)
	for {
		r, err := src.Read(buf[:])
		if r > 0 {
			if err := mt.take(ctx, r, down); err != nil {
				return err
			}
			w, werr := dst.Write(buf[:r])
			n.Add(uint64(w))
			if werr != nil {
				return werr
			}
		}
		if errors.Is(err, io.EOF) {
			if cw, ok := dst.(interface{ CloseWrite() error }); ok {
				return cw.CloseWrite()
			}
			return nil
		}
		if err != nil {
			return err
		}
	}
}

func (h handler) HandleUDP(ctx context.Context, in crossloom.PacketConn, m *crossloom.Metadata) {
	defer in.Close()
	m.Network = crossloom.UDP
	_, a, err := h.admit(m)
	if a != nil {
		defer a.release()
	}
	mt := meter{h.c, a, m.User}
	if err != nil {
		h.c.reject(m, err)
		_ = reply(in, err)
		return
	}
	c, ctx := h.c.open(ctx, m)
	if c == nil {
		_ = reply(in, errClosing)
		return
	}
	if err := reply(in, nil); err != nil {
		h.c.finish(c, err)
		return
	}
	stop := context.AfterFunc(ctx, func() { in.Close() })
	defer stop()

	var mu sync.Mutex
	legs := map[string]crossloom.PacketConn{}
	var readers sync.WaitGroup
	buf := make([]byte, protocol.MaxFrame)
	for {
		var n int
		var dest crossloom.Addr
		n, dest, err = in.ReadPacket(buf)
		if err != nil {
			break
		}
		meta := *m
		meta.Dest = dest
		s := h.c.live.Load()
		tag, ok := route(s.rules, &meta)
		if !ok || !dest.IsValid() {
			c.dropped.Add(1)
			continue
		}
		mu.Lock()
		out := legs[tag]
		mu.Unlock()
		l := c.leg(tag)
		if out == nil {
			var lerr error
			if out, lerr = s.outbounds[tag].inst.ListenUDP(ctx, &meta); lerr != nil {
				c.dropped.Add(1)
				continue
			}
			mu.Lock()
			legs[tag] = out
			mu.Unlock()
			readers.Go(func() {
				p := make([]byte, protocol.MaxFrame)
				for {
					n, src, err := out.ReadPacket(p)
					if err != nil {
						break
					}
					if mt.take(ctx, n, true) != nil {
						break
					}
					if w, err := in.WritePacket(p[:n], src); err == nil {
						l.down.Add(uint64(w))
					} else {
						c.dropped.Add(1)
					}
				}
				mu.Lock()
				if legs[tag] == out {
					delete(legs, tag)
				}
				mu.Unlock()
				out.Close()
			})
		}
		if err = mt.take(ctx, n, false); err != nil {
			break
		}
		if w, werr := out.WritePacket(buf[:n], dest); werr == nil {
			l.up.Add(uint64(w))
		} else {
			c.dropped.Add(1)
		}
	}
	mu.Lock()
	for _, out := range legs {
		out.Close()
	}
	mu.Unlock()
	readers.Wait()
	if ctx.Err() != nil {
		err = ctx.Err()
	} else if errors.Is(err, io.EOF) || errors.Is(err, net.ErrClosed) {
		err = nil
	}
	h.c.finish(c, err)
}
