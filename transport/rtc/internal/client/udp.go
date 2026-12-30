package client

import (
	"context"
	crand "crypto/rand"
	"encoding/binary"
	"errors"
	"net"
	"sync"
	"time"

	"github.com/crossloom/crossloom/pkg/crossloom"

	"github.com/crossloom/crossloom/transport/rtc/internal/logger"
	"github.com/crossloom/crossloom/transport/rtc/internal/transport"
	"github.com/crossloom/crossloom/transport/rtc/internal/tunnelcore"
	"github.com/crossloom/crossloom/transport/rtc/internal/udpwire"
)

// a flow is one target of one UDP. its packets go sealed over the datagram lane
// of the transport, which may lose them
type clientUDPFlow struct {
	conn     *UDP
	target   udpwire.Endpoint
	lastSeen time.Time
}

type clientUDPFlowKey struct {
	conn   *UDP
	target udpwire.Endpoint
}

const (
	// how long a packet waits for the lane before it is dropped
	datagramReadyTimeout = time.Second
	datagramPollDelay    = 2 * time.Millisecond

	udpQueue = 256
)

var errLaneBusy = errors.New("the datagram lane takes nothing")

func udpAAD() []byte { return []byte(tunnelcore.UDPRecordAAD) }

type datagram struct {
	from crossloom.Addr
	data []byte
}

type UDP struct {
	c      *Client
	in     chan datagram
	ctx    context.Context
	cancel context.CancelFunc
	once   sync.Once
}

func (c *Client) ListenUDP(ctx context.Context) (*UDP, error) {
	if _, err := c.ready(ctx); err != nil {
		return nil, err
	}
	u := &UDP{c: c, in: make(chan datagram, udpQueue)}
	u.ctx, u.cancel = context.WithCancel(context.Background())
	return u, nil
}

// tells whether the service carries packets at all
func (u *UDP) Lane() bool { return u.c.ln.Features().Datagram }

// gives the reader a packet, or drops it if the reader is slow
func (u *UDP) Deliver(p []byte, from crossloom.Addr) {
	select {
	case u.in <- datagram{from, p}:
	default:
	}
}

func (u *UDP) ReadPacket(p []byte) (int, crossloom.Addr, error) {
	select {
	case d := <-u.in:
		return copy(p, d.data), d.from, nil
	case <-u.ctx.Done():
	case <-u.c.done:
	}
	return 0, crossloom.Addr{}, net.ErrClosed
}

func (u *UDP) WritePacket(p []byte, addr crossloom.Addr) (int, error) {
	target := udpwire.EndpointOf(addr)
	wire, err := udpwire.Encode(udpwire.Frame{
		Type: udpwire.FrameTypePacket, FlowID: u.c.udpFlowID(u, target), Endpoint: target, Payload: p,
	})
	if err != nil {
		return 0, err
	}
	record, err := u.c.sealDatagram(wire)
	if err != nil {
		return 0, err
	}
	lane, ok := u.c.ln.(transport.DatagramTransport)
	if !ok || !u.Lane() {
		return 0, transport.ErrDatagramUnsupported
	}
	if !waitDatagramReady(u.ctx, lane, datagramReadyTimeout) {
		return 0, errLaneBusy
	}
	if err := lane.SendDatagram(record); err != nil {
		return 0, err
	}
	return len(p), nil
}

func (u *UDP) Close() error {
	u.once.Do(func() {
		u.cancel()
		u.c.removeUDPFlows(func(f clientUDPFlow) bool { return f.conn == u })
	})
	return nil
}

func (c *Client) onDatagram(record []byte) {
	wire, err := c.openDatagram(record)
	if err != nil {
		logger.Debugf("drop udp datagram: %v", err)
		return
	}
	frame, err := udpwire.Decode(wire)
	if err != nil || frame.Type != udpwire.FrameTypePacket {
		return
	}
	c.udpMu.Lock()
	flow, ok := c.udpFlows[frame.FlowID]
	if ok {
		flow.lastSeen = time.Now()
		c.udpFlows[frame.FlowID] = flow
	}
	c.udpMu.Unlock()
	if !ok {
		return
	}
	flow.conn.Deliver(frame.Payload, frame.Endpoint.Addr())
}

func (c *Client) udpFlowID(conn *UDP, target udpwire.Endpoint) uint64 {
	c.udpMu.Lock()
	defer c.udpMu.Unlock()
	key := clientUDPFlowKey{conn, target}
	id, ok := c.udpFlowIndex[key]
	for !ok {
		id = randomUDPFlowID()
		_, taken := c.udpFlows[id]
		ok = id != 0 && !taken
	}
	c.udpFlowIndex[key] = id
	c.udpFlows[id] = clientUDPFlow{conn: conn, target: target, lastSeen: time.Now()}
	return id
}

func randomUDPFlowID() uint64 {
	var b [8]byte
	_, _ = crand.Read(b[:])
	return binary.BigEndian.Uint64(b[:])
}

func (c *Client) sweepUDPFlows(ctx context.Context, idle time.Duration) {
	ticker := time.NewTicker(max(idle/4, time.Millisecond))
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			c.removeUDPFlows(func(f clientUDPFlow) bool { return now.Sub(f.lastSeen) >= idle })
		}
	}
}

// forgets the flows and tells the server
func (c *Client) removeUDPFlows(which func(clientUDPFlow) bool) {
	var closed []uint64
	c.udpMu.Lock()
	for id, flow := range c.udpFlows {
		if which(flow) {
			delete(c.udpFlows, id)
			delete(c.udpFlowIndex, clientUDPFlowKey{flow.conn, flow.target})
			closed = append(closed, id)
		}
	}
	c.udpMu.Unlock()
	lane, ok := c.ln.(transport.DatagramTransport)
	if !ok || !lane.DatagramCanSend() {
		return
	}
	for _, id := range closed {
		wire, err := udpwire.Encode(udpwire.Frame{Type: udpwire.FrameTypeClose, FlowID: id})
		if err != nil {
			continue
		}
		if record, err := c.sealDatagram(wire); err == nil {
			_ = lane.SendDatagram(record)
		}
	}
}

func waitDatagramReady(ctx context.Context, lane transport.DatagramTransport, wait time.Duration) bool {
	if lane.DatagramCanSend() {
		return true
	}
	ctx, cancel := context.WithTimeout(ctx, wait)
	defer cancel()
	poll := time.NewTicker(datagramPollDelay)
	defer poll.Stop()
	for {
		select {
		case <-ctx.Done():
			return false
		case <-poll.C:
			if lane.DatagramCanSend() {
				return true
			}
		}
	}
}
