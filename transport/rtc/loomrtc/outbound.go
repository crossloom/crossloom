// package loomrtc is the inbound and the outbound that speak the protocol of olcrtc
package loomrtc

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"time"

	"github.com/crossloom/crossloom/pkg/crossloom"
	"github.com/crossloom/crossloom/protocol"

	"github.com/crossloom/crossloom/transport/rtc/internal/room"
	"github.com/crossloom/crossloom/transport/rtc/internal/transport"
)

func init() {
	crossloom.RegisterOutbound("loomrtc", newOutbound)
	crossloom.RegisterInbound("loomrtc", newInbound)
}

type outboundSettings struct {
	room.DialerSettings
	// forget the flow to a target that is silent for so long
	UDPTimeout crossloom.Duration `json:"udp_timeout"`
	// queries to port 53 go as dns over tcp in a stream, nothing is lost
	// there
	DNSOverTCP bool `json:"dns_over_tcp"`
}

type outbound struct {
	d          *room.Dialer
	dnsOverTCP bool
}

func newOutbound(raw json.RawMessage) (crossloom.Outbound, error) {
	var s outboundSettings
	if err := crossloom.DecodeSettings(raw, &s); err != nil {
		return nil, fmt.Errorf("loomrtc: %w", err)
	}
	d, err := s.New(time.Duration(s.UDPTimeout))
	if err != nil {
		return nil, fmt.Errorf("loomrtc: %w", err)
	}
	return &outbound{d, s.DNSOverTCP}, nil
}

func (o *outbound) Close() error { return o.d.Close() }

type request struct {
	Cmd  string `json:"cmd"`
	Addr string `json:"addr"`
	Port int    `json:"port"`
}

func (o *outbound) DialTCP(ctx context.Context, m *crossloom.Metadata) (net.Conn, error) {
	return o.dial(ctx, m.Dest)
}

func (o *outbound) dial(ctx context.Context, dest crossloom.Addr) (net.Conn, error) {
	c, err := o.d.Dial(ctx)
	if err != nil {
		return nil, err
	}
	stop := context.AfterFunc(ctx, func() { c.Close() })
	err = connect(c, dest)
	if !stop() {
		err = errors.Join(ctx.Err(), err)
	}
	if err != nil {
		c.Close()
		return nil, err
	}
	return c, nil
}

func connect(c net.Conn, dest crossloom.Addr) error {
	host := dest.Domain
	if dest.IP.IsValid() {
		host = dest.IP.String()
	}
	b, err := json.Marshal(request{"connect", host, int(dest.Port)})
	if err != nil {
		return err
	}
	if _, err := c.Write(b); err != nil {
		return err
	}
	var code [1]byte
	if _, err := io.ReadFull(c, code[:]); err != nil {
		return err
	}
	return errorOf(code[0])
}

// the answer is a reply code of socks5. has only 0 and 4
var statuses = map[byte]protocol.StatusError{
	2: protocol.StatusRejected,
	3: protocol.StatusNetwork,
	4: protocol.StatusHost,
	5: protocol.StatusRefused,
	6: protocol.StatusTimeout,
}

func errorOf(code byte) error {
	if code == 0 {
		return nil
	}
	if s, ok := statuses[code]; ok {
		return s
	}
	return protocol.StatusError(protocol.StatusFailure)
}

func codeOf(err error) byte {
	s := protocol.StatusOf(err)
	if s == protocol.StatusOK {
		return 0
	}
	if s == protocol.StatusUnauthorized {
		s = protocol.StatusRejected
	}
	for code, status := range statuses {
		if byte(status) == s {
			return code
		}
	}
	return 1
}

func (o *outbound) ListenUDP(ctx context.Context, _ *crossloom.Metadata) (crossloom.PacketConn, error) {
	u, err := o.d.ListenUDP(ctx)
	if err != nil {
		return nil, err
	}
	if !o.dnsOverTCP {
		if !u.Lane() {
			u.Close()
			return nil, transport.ErrDatagramUnsupported
		}
		return u, nil
	}
	d := &dnsConn{UDP: u, o: o}
	d.ctx, d.cancel = context.WithCancel(context.WithoutCancel(ctx))
	return d, nil
}

type dnsConn struct {
	*room.UDP
	o      *outbound
	ctx    context.Context
	cancel context.CancelFunc
}

// the time a resolver waits for an answer
const dnsTimeout = 5 * time.Second

func (c *dnsConn) WritePacket(p []byte, addr crossloom.Addr) (int, error) {
	if addr.Port != 53 {
		return c.UDP.WritePacket(p, addr)
	}
	query := binary.BigEndian.AppendUint16(nil, uint16(len(p)))
	query = append(query, p...)
	go func() {
		ctx, cancel := context.WithTimeout(c.ctx, dnsTimeout)
		defer cancel()
		// a lost query is asked again by whoever sent it
		if answer, err := c.ask(ctx, addr, query); err == nil {
			c.Deliver(answer, addr)
		}
	}()
	return len(p), nil
}

func (c *dnsConn) ask(ctx context.Context, addr crossloom.Addr, query []byte) ([]byte, error) {
	s, err := c.o.dial(ctx, addr)
	if err != nil {
		return nil, err
	}
	defer s.Close()
	defer context.AfterFunc(ctx, func() { s.Close() })()
	if _, err := s.Write(query); err != nil {
		return nil, err
	}
	var size [2]byte
	if _, err := io.ReadFull(s, size[:]); err != nil {
		return nil, err
	}
	answer := make([]byte, binary.BigEndian.Uint16(size[:]))
	_, err = io.ReadFull(s, answer)
	return answer, err
}

func (c *dnsConn) Close() error {
	c.cancel()
	return c.UDP.Close()
}
