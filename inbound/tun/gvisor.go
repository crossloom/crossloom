package tun

import (
	"fmt"
	"io"
	"math"
	"net"
	"net/netip"
	"sync"

	"gvisor.dev/gvisor/pkg/tcpip"
	"gvisor.dev/gvisor/pkg/tcpip/adapters/gonet"
	"gvisor.dev/gvisor/pkg/tcpip/header"
	"gvisor.dev/gvisor/pkg/tcpip/network/ipv4"
	"gvisor.dev/gvisor/pkg/tcpip/network/ipv6"
	"gvisor.dev/gvisor/pkg/tcpip/stack"
	"gvisor.dev/gvisor/pkg/tcpip/transport/tcp"
	"gvisor.dev/gvisor/pkg/tcpip/transport/udp"
	"gvisor.dev/gvisor/pkg/waiter"
)

const nicID = 1

type gvisorStack struct {
	dev     device
	link    *link
	st      *stack.Stack
	workers sync.WaitGroup
}

func startGvisor(dev device, mtu uint32, f flows) (io.Closer, error) {
	st := stack.New(stack.Options{
		NetworkProtocols:   []stack.NetworkProtocolFactory{ipv4.NewProtocol, ipv6.NewProtocol},
		TransportProtocols: []stack.TransportProtocolFactory{tcp.NewProtocol, udp.NewProtocol},
	})
	ep := newLink(dev, mtu)
	if err := st.CreateNIC(nicID, ep); err != nil {
		st.Close()
		return nil, fmt.Errorf("create NIC: %v", err)
	}
	// take packets for any address and answer from any: every destination
	// behind the device is ours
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
	// rack walks every unacked segment on each ack and holds parallel
	// connections to a fraction of their speed. the device loses nothing,
	// so sack recovery is enough
	rec := tcpip.TCPRecovery(0)
	st.SetTransportProtocolOption(tcp.ProtocolNumber, &rec)
	// no time-wait: the forwarder is not a listener, so the stack drops a
	// new syn for a connection still in time-wait, and the system reuses a
	// source port after a few thousand connections to one destination. the
	// peer is the local system, there are no late segments to wait for
	wait := tcpip.TCPTimeWaitTimeoutOption(0)
	st.SetTransportProtocolOption(tcp.ProtocolNumber, &wait)

	// the forwarder wants a cap on pending handshakes; it is out of reach
	// on purpose
	tcpFwd := tcp.NewForwarder(st, 0, math.MaxInt32, func(r *tcp.ForwarderRequest) {
		src, dst := gvisorEndpoints(r.ID())
		f.tcp(src, dst, gvisorRequest{r})
	})
	st.SetTransportProtocolHandler(tcp.ProtocolNumber, tcpFwd.HandlePacket)
	udpFwd := udp.NewForwarder(st, func(r *udp.ForwarderRequest) bool {
		var wq waiter.Queue
		ep, err := r.CreateEndpoint(&wq)
		if err != nil {
			return false
		}
		src, dst := gvisorEndpoints(r.ID())
		f.udp(src, dst, gonet.NewUDPConn(&wq, ep))
		return true
	})
	st.SetTransportProtocolHandler(udp.ProtocolNumber, udpFwd.HandlePacket)

	g := &gvisorStack{dev: dev, link: ep, st: st}
	g.workers.Go(ep.read)
	g.workers.Go(ep.write)
	return g, nil
}

func (g *gvisorStack) Close() error {
	err := g.dev.Close()
	g.link.stop()
	g.st.Close()
	g.workers.Wait()
	return err
}

func gvisorEndpoints(id stack.TransportEndpointID) (src, dst netip.AddrPort) {
	src = netip.AddrPortFrom(id.Remote.Addr().Unmap(), id.Remote.Port())
	dst = netip.AddrPortFrom(id.Local.Addr().Unmap(), id.Local.Port())
	return src, dst
}

type gvisorRequest struct{ r *tcp.ForwarderRequest }

func (g gvisorRequest) Accept() (net.Conn, error) {
	var wq waiter.Queue
	ep, err := g.r.CreateEndpoint(&wq)
	if err != nil {
		g.r.Complete(true)
		return nil, fmt.Errorf("%v", err)
	}
	g.r.Complete(false)
	return gonet.NewTCPConn(&wq, ep), nil
}

func (g gvisorRequest) Reject() { g.r.Complete(true) }
