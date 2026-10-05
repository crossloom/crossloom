package tun

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/netip"
	"os"
	"sync"
	"time"

	"github.com/crossloom/crossloom/pkg/crossloom"
	"gvisor.dev/gvisor/pkg/buffer"
	"gvisor.dev/gvisor/pkg/tcpip"
	"gvisor.dev/gvisor/pkg/tcpip/adapters/gonet"
	"gvisor.dev/gvisor/pkg/tcpip/header"
	"gvisor.dev/gvisor/pkg/tcpip/link/channel"
	"gvisor.dev/gvisor/pkg/tcpip/network/ipv4"
	"gvisor.dev/gvisor/pkg/tcpip/network/ipv6"
	"gvisor.dev/gvisor/pkg/tcpip/stack"
	"gvisor.dev/gvisor/pkg/tcpip/transport/tcp"
	"gvisor.dev/gvisor/pkg/tcpip/transport/udp"
	"gvisor.dev/gvisor/pkg/waiter"
)

const (
	nicID = 1
	// queue is the number of packets the stack may buffer on the way to
	// the device. It is a buffer, not a cap on connections.
	queue = 1024
)

type engine struct {
	dev        device
	ep         *channel.Endpoint
	st         *stack.Stack
	udpTimeout time.Duration
	cancel     context.CancelFunc
	workers    sync.WaitGroup
}

func start(ctx context.Context, dev device, h crossloom.Handler, mtu uint32, udpTimeout time.Duration) (*engine, error) {
	st := stack.New(stack.Options{
		NetworkProtocols:   []stack.NetworkProtocolFactory{ipv4.NewProtocol, ipv6.NewProtocol},
		TransportProtocols: []stack.TransportProtocolFactory{tcp.NewProtocol, udp.NewProtocol},
	})
	ep := channel.New(queue, mtu, "")
	if err := st.CreateNIC(nicID, ep); err != nil {
		st.Close()
		return nil, fmt.Errorf("create NIC: %v", err)
	}
	// Accept packets for any address and answer from any address: every
	// destination behind the device is handled here.
	if err := st.SetPromiscuousMode(nicID, true); err != nil {
		st.Close()
		return nil, fmt.Errorf("promiscuous mode: %v", err)
	}
	if err := st.SetSpoofing(nicID, true); err != nil {
		st.Close()
		return nil, fmt.Errorf("spoofing: %v", err)
	}
	st.SetRouteTable([]tcpip.Route{
		{Destination: header.IPv4EmptySubnet, NIC: nicID},
		{Destination: header.IPv6EmptySubnet, NIC: nicID},
	})
	sack := tcpip.TCPSACKEnabled(true)
	st.SetTransportProtocolOption(tcp.ProtocolNumber, &sack)

	ctx, cancel := context.WithCancel(ctx)
	e := &engine{dev: dev, ep: ep, st: st, udpTimeout: udpTimeout, cancel: cancel}

	// The handshake of a forwarded connection is finished only after the
	// outbound has connected, so a refused destination gets a RST. The
	// forwarder needs a cap on such pending handshakes; it is set out of
	// reach on purpose.
	tcpFwd := tcp.NewForwarder(st, 0, math.MaxInt32, func(r *tcp.ForwarderRequest) {
		e.workers.Go(func() { e.handleTCP(ctx, r, h) })
	})
	st.SetTransportProtocolHandler(tcp.ProtocolNumber, tcpFwd.HandlePacket)
	udpFwd := udp.NewForwarder(st, func(r *udp.ForwarderRequest) bool {
		return e.handleUDP(ctx, r, h)
	})
	st.SetTransportProtocolHandler(udp.ProtocolNumber, udpFwd.HandlePacket)

	e.workers.Go(func() { e.readDevice() })
	e.workers.Go(func() { e.writeDevice(ctx) })
	return e, nil
}

func (e *engine) close() error {
	e.cancel()
	err := e.dev.Close()
	e.ep.Close()
	e.st.Close()
	e.workers.Wait()
	return err
}

func (e *engine) readDevice() {
	buf := make([]byte, 1<<16)
	for {
		n, err := e.dev.ReadPacket(buf)
		if err != nil {
			return
		}
		var proto tcpip.NetworkProtocolNumber
		switch {
		case n >= header.IPv4MinimumSize && buf[0]>>4 == 4:
			proto = header.IPv4ProtocolNumber
		case n >= header.IPv6MinimumSize && buf[0]>>4 == 6:
			proto = header.IPv6ProtocolNumber
		default:
			continue
		}
		pkt := stack.NewPacketBuffer(stack.PacketBufferOptions{
			Payload: buffer.MakeWithData(buf[:n]),
		})
		e.ep.InjectInbound(proto, pkt)
		pkt.DecRef()
	}
}

func (e *engine) writeDevice(ctx context.Context) {
	for {
		pkt := e.ep.ReadContext(ctx)
		if pkt == nil {
			return
		}
		v := pkt.ToView()
		err := e.dev.WritePacket(v.AsSlice())
		v.Release()
		pkt.DecRef()
		if err != nil && errors.Is(err, net.ErrClosed) {
			return
		}
	}
}

func endpoints(id stack.TransportEndpointID) (netip.AddrPort, crossloom.Addr) {
	src := netip.AddrPortFrom(id.Remote.Addr().Unmap(), id.Remote.Port())
	dst := crossloom.Addr{IP: id.Local.Addr().Unmap(), Port: id.Local.Port()}
	return src, dst
}

func (e *engine) handleTCP(ctx context.Context, r *tcp.ForwarderRequest, h crossloom.Handler) {
	src, dst := endpoints(r.ID())
	c := &tcpConn{req: r}
	h.HandleTCP(ctx, c, &crossloom.Metadata{Source: src, Dest: dst})
}

// tcpConn completes the handshake when the core replies. The core does
// not touch the connection before that.
type tcpConn struct {
	*gonet.TCPConn
	req  *tcp.ForwarderRequest
	done bool
}

func (c *tcpConn) Reply(err error) error {
	if c.done {
		return nil
	}
	c.done = true
	if err != nil {
		c.req.Complete(true)
		return nil
	}
	var wq waiter.Queue
	ep, terr := c.req.CreateEndpoint(&wq)
	if terr != nil {
		c.req.Complete(true)
		return fmt.Errorf("tun: %v", terr)
	}
	c.req.Complete(false)
	c.TCPConn = gonet.NewTCPConn(&wq, ep)
	return nil
}

func (c *tcpConn) Close() error {
	if c.TCPConn == nil {
		if !c.done {
			c.done = true
			c.req.Complete(true)
		}
		return nil
	}
	return c.TCPConn.Close()
}

func (e *engine) handleUDP(ctx context.Context, r *udp.ForwarderRequest, h crossloom.Handler) bool {
	var wq waiter.Queue
	ep, err := r.CreateEndpoint(&wq)
	if err != nil {
		return false
	}
	src, dst := endpoints(r.ID())
	c := &udpConn{conn: gonet.NewUDPConn(&wq, ep), dest: dst, timeout: e.udpTimeout}
	e.workers.Go(func() {
		h.HandleUDP(ctx, c, &crossloom.Metadata{Source: src, Dest: dst})
	})
	return true
}

// udpConn is one flow: a fixed source and destination.
type udpConn struct {
	conn    *gonet.UDPConn
	dest    crossloom.Addr
	timeout time.Duration
}

func (c *udpConn) ReadPacket(p []byte) (int, crossloom.Addr, error) {
	if c.timeout > 0 {
		c.conn.SetReadDeadline(time.Now().Add(c.timeout))
	}
	n, err := c.conn.Read(p)
	if errors.Is(err, os.ErrDeadlineExceeded) {
		err = io.EOF // an idle flow ends normally
	}
	if err != nil {
		return 0, crossloom.Addr{}, err
	}
	return n, c.dest, nil
}

// WritePacket sends p back to the flow's source. The flow has a single
// peer, so replies always appear to come from the original destination.
func (c *udpConn) WritePacket(p []byte, _ crossloom.Addr) (int, error) {
	return c.conn.Write(p)
}

func (c *udpConn) Close() error { return c.conn.Close() }
