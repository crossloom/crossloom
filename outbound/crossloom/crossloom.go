// client side of the protocol: every connection is a new stream over the
// transport
package crossloom

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"net"
	"sync"

	"github.com/crossloom/crossloom/pkg/crossloom"
	"github.com/crossloom/crossloom/protocol"
)

func init() { crossloom.RegisterOutbound("crossloom", New) }

type settings struct {
	Transport crossloom.Spec `json:"transport"`
	Key       string         `json:"key"`
	// return without waiting for the status, so the first bytes leave with
	// the request. the status is read on the first Read, which fails if it
	// is not ok; by then the inbound has told its client "connected"
	Early bool `json:"early"`
}

type outbound struct {
	settings
	d crossloom.Dialer
}

func New(raw json.RawMessage) (crossloom.Outbound, error) {
	o := &outbound{}
	if err := crossloom.DecodeSettings(raw, &o.settings); err != nil {
		return nil, err
	}
	if len(o.Key) == 0 || len(o.Key) > 255 {
		return nil, errors.New("crossloom: key must be 1 to 255 bytes")
	}
	if o.Transport.Type == "" {
		return nil, errors.New("crossloom: transport is required")
	}
	d, err := crossloom.NewDialer(o.Transport)
	if err != nil {
		return nil, err
	}
	o.d = d
	return o, nil
}

func (o *outbound) Close() error { return o.d.Close() }

// dials a stream and sends the request; waits for the status unless early. ctx
// bounds only the opening
func (o *outbound) open(ctx context.Context, q protocol.Request) (net.Conn, *bufio.Reader, error) {
	q.Key = o.Key
	req, err := q.Append(nil)
	if err != nil {
		return nil, nil, err
	}
	c, err := o.d.Dial(ctx)
	if err != nil {
		return nil, nil, err
	}
	stop := context.AfterFunc(ctx, func() { c.Close() })
	r := bufio.NewReader(c)
	_, err = c.Write(req)
	if err == nil && !o.Early {
		err = protocol.ReadStatus(r)
	}
	if !stop() {
		err = errors.Join(ctx.Err(), err)
	}
	if err != nil {
		c.Close()
		return nil, nil, err
	}
	return c, r, nil
}

func (o *outbound) DialTCP(ctx context.Context, m *crossloom.Metadata) (net.Conn, error) {
	c, r, err := o.open(ctx, protocol.Request{Command: protocol.CommandTCP, Addr: m.Dest})
	if err != nil {
		return nil, err
	}
	conn := &protocol.Conn{Conn: c, R: r}
	if !o.Early {
		return conn, nil
	}
	return &earlyConn{Conn: conn}, nil
}

func (o *outbound) ListenUDP(ctx context.Context, m *crossloom.Metadata) (crossloom.PacketConn, error) {
	c, r, err := o.open(ctx, protocol.Request{Command: protocol.CommandUDP})
	if err != nil {
		return nil, err
	}
	pc := protocol.NewPacketConn(c, r)
	if !o.Early {
		return pc, nil
	}
	return &earlyPacketConn{PacketConn: pc, r: r}, nil
}

// reads the status before the first data byte
type earlyConn struct {
	*protocol.Conn
	once sync.Once
	err  error
	read bool // status has been read; reader goroutine only
}

func (c *earlyConn) Read(p []byte) (int, error) {
	c.once.Do(func() { c.err = protocol.ReadStatus(c.R) })
	c.read = true
	if c.err != nil {
		return 0, c.err
	}
	return c.Conn.Read(p)
}

// hides the transport until the status is consumed
func (c *earlyConn) UnwrapRead() net.Conn {
	if !c.read || c.err != nil {
		return nil
	}
	return c.Conn.UnwrapRead()
}

type earlyPacketConn struct {
	*protocol.PacketConn
	r    *bufio.Reader
	once sync.Once
	err  error
}

func (c *earlyPacketConn) ReadPacket(p []byte) (int, crossloom.Addr, error) {
	c.once.Do(func() { c.err = protocol.ReadStatus(c.r) })
	if c.err != nil {
		return 0, crossloom.Addr{}, c.err
	}
	return c.PacketConn.ReadPacket(p)
}
