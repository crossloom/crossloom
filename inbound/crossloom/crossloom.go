// Package crossloom is the server side of the crossloom protocol: it
// accepts streams from a transport, reads one request from each and hands
// the connection to the core.
//
// Closing the inbound stops accepting; connections already handed to the
// core continue.
package crossloom

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/netip"
	"sync"
	"time"

	"github.com/crossloom/crossloom/pkg/crossloom"
	"github.com/crossloom/crossloom/protocol"
)

func init() { crossloom.RegisterInbound("crossloom", New) }

type settings struct {
	Transport crossloom.Spec `json:"transport"`
	// RequestTimeout bounds how long a stream may take to send its
	// request. Zero waits forever.
	RequestTimeout crossloom.Duration `json:"request_timeout"`
}

type inbound struct {
	settings
	ln crossloom.Listener
	wg sync.WaitGroup
}

func New(raw json.RawMessage) (crossloom.Inbound, error) {
	in := &inbound{}
	if err := crossloom.DecodeSettings(raw, &in.settings); err != nil {
		return nil, err
	}
	if in.Transport.Type == "" {
		return nil, errors.New("crossloom: transport is required")
	}
	ln, err := crossloom.NewListener(in.Transport)
	if err != nil {
		return nil, err
	}
	in.ln = ln
	return in, nil
}

func (in *inbound) Start(ctx context.Context, h crossloom.Handler) error {
	if err := in.ln.Listen(); err != nil {
		return err
	}
	in.wg.Go(func() {
		for {
			c, err := in.ln.Accept()
			if err != nil {
				if errors.Is(err, net.ErrClosed) {
					return
				}
				// Accept failures such as EMFILE repeat at once; pause
				// instead of spinning.
				time.Sleep(50 * time.Millisecond)
				continue
			}
			go in.serve(ctx, c, h)
		}
	})
	return nil
}

func (in *inbound) Close() error {
	err := in.ln.Close()
	in.wg.Wait()
	return err
}

func (in *inbound) serve(ctx context.Context, c net.Conn, h crossloom.Handler) {
	if in.RequestTimeout > 0 {
		_ = c.SetReadDeadline(time.Now().Add(time.Duration(in.RequestTimeout)))
	}
	r := bufio.NewReader(c)
	q, err := protocol.ReadRequest(r)
	if err != nil {
		c.Close()
		return
	}
	_ = c.SetReadDeadline(time.Time{})
	m := &crossloom.Metadata{Dest: q.Addr, Key: q.Key}
	if ap, err := netip.ParseAddrPort(c.RemoteAddr().String()); err == nil {
		m.Source = netip.AddrPortFrom(ap.Addr().Unmap(), ap.Port())
	}
	conn := &replyConn{Conn: protocol.Conn{Conn: c, R: r}}
	if q.Command == protocol.CommandTCP {
		h.HandleTCP(ctx, conn, m)
		return
	}
	h.HandleUDP(ctx, &replyPacketConn{PacketConn: protocol.NewPacketConn(c, r), conn: c}, m)
}

func writeStatus(c net.Conn, err error) error {
	_, werr := c.Write([]byte{protocol.StatusOf(err)})
	return werr
}

type replyConn struct{ protocol.Conn }

func (c *replyConn) Reply(err error) error { return writeStatus(c.Conn.Conn, err) }

type replyPacketConn struct {
	*protocol.PacketConn
	conn net.Conn
}

func (c *replyPacketConn) Reply(err error) error { return writeStatus(c.conn, err) }
