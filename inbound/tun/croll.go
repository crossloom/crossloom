package tun

import (
	"io"
	"net"
	"net/netip"

	"github.com/crossloom/croll/pkg/croll"
)

func startCroll(dev device, mtu uint32, s *crollSettings, f flows) (io.Closer, error) {
	var d croll.Device = dev
	if off, ok := dev.(offloader); ok {
		d = crollOffloader{dev, off}
	}
	return croll.New(d, croll.Config{
		MTU:        mtu,
		RecvBuffer: s.RecvBuffer,
		SendBuffer: s.SendBuffer,
		Congestion: s.Congestion,
		// the peer is the local system: no late segments to wait for
		TimeWait: 0,
		// packets come straight from the local system, and with offload
		// their checksums are not filled in
		RxChecksumOffload: true,
		TCP: func(r *croll.TCPRequest) {
			fl := r.Flow()
			f.tcp(unmap(fl.Src), unmap(fl.Dst), crollRequest{r})
		},
		UDP: func(c *croll.UDPConn) {
			fl := c.Flow()
			f.udp(unmap(fl.Src), unmap(fl.Dst), c)
		},
	})
}

func unmap(a netip.AddrPort) netip.AddrPort { return netip.AddrPortFrom(a.Addr().Unmap(), a.Port()) }

type crollRequest struct{ r *croll.TCPRequest }

func (c crollRequest) Accept() (net.Conn, error) {
	conn, err := c.r.Accept()
	if err != nil {
		return nil, err
	}
	return conn, nil
}

func (c crollRequest) Reject() { c.r.Reject() }

type crollOffloader struct {
	device
	off offloader
}

func (c crollOffloader) WriteOffload(parts [][]byte, o croll.Offload) error {
	return c.off.WriteOffload(parts, offload{
		headers:    o.Headers,
		csumStart:  o.CsumStart,
		csumOffset: o.CsumOffset,
		mss:        o.MSS,
		ipv6:       o.IPv6,
	})
}
