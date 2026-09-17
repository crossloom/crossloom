// Package socks implements a SOCKS5 server (RFC 1928) with CONNECT and UDP
// ASSOCIATE and no authentication. BIND is answered with "command not
// supported".
//
// Closing the inbound stops accepting; connections already handed to the
// core continue.
package socks

import (
	"bufio"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/netip"
	"sync"
	"syscall"
	"time"

	"github.com/crossloom/crossloom/pkg/crossloom"
)

func init() { crossloom.RegisterInbound("socks", New) }

const (
	cmdConnect   = 1
	cmdBind      = 2
	cmdAssociate = 3

	atypIPv4   = 1
	atypDomain = 3
	atypIPv6   = 4

	repSucceeded          = 0
	repFailure            = 1
	repNotAllowed         = 2
	repNetworkUnreachable = 3
	repHostUnreachable    = 4
	repRefused            = 5
	repTTLExpired         = 6
	repCommand            = 7
	repAddressType        = 8
)

type settings struct {
	Listen string `json:"listen"`
	// HandshakeTimeout bounds the negotiation and request. Zero waits
	// forever.
	HandshakeTimeout crossloom.Duration `json:"handshake_timeout"`
}

type inbound struct {
	settings
	ln net.Listener
	wg sync.WaitGroup
}

func New(raw json.RawMessage) (crossloom.Inbound, error) {
	in := &inbound{}
	if err := crossloom.DecodeSettings(raw, &in.settings); err != nil {
		return nil, err
	}
	if _, _, err := net.SplitHostPort(in.Listen); err != nil {
		return nil, errors.New("socks: listen must be host:port")
	}
	return in, nil
}

func (in *inbound) Start(ctx context.Context, h crossloom.Handler) error {
	ln, err := net.Listen("tcp", in.Listen)
	if err != nil {
		return err
	}
	in.ln = ln
	in.wg.Go(func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				if errors.Is(err, net.ErrClosed) {
					return
				}
				time.Sleep(50 * time.Millisecond)
				continue
			}
			go in.serve(ctx, c.(*net.TCPConn), h)
		}
	})
	return nil
}

func (in *inbound) Close() error {
	if in.ln == nil {
		return nil
	}
	err := in.ln.Close()
	in.wg.Wait()
	return err
}

var errProtocol = errors.New("socks: protocol error")

func (in *inbound) serve(ctx context.Context, c *net.TCPConn, h crossloom.Handler) {
	if in.HandshakeTimeout > 0 {
		_ = c.SetDeadline(time.Now().Add(time.Duration(in.HandshakeTimeout)))
	}
	r := bufio.NewReader(c)
	cmd, dest, err := handshake(c, r)
	if err != nil {
		c.Close()
		return
	}
	_ = c.SetDeadline(time.Time{})
	m := &crossloom.Metadata{Source: unmap(c.RemoteAddr().(*net.TCPAddr).AddrPort()), Dest: dest}
	switch cmd {
	case cmdConnect:
		h.HandleTCP(ctx, &conn{TCPConn: c, r: r}, m)
	case cmdAssociate:
		associate(ctx, c, r, dest, m, h)
	}
}

func unmap(ap netip.AddrPort) netip.AddrPort {
	return netip.AddrPortFrom(ap.Addr().Unmap(), ap.Port())
}

// handshake negotiates "no authentication" and reads the request. It
// answers errors itself.
func handshake(c net.Conn, r *bufio.Reader) (byte, crossloom.Addr, error) {
	var head [2]byte
	if _, err := io.ReadFull(r, head[:]); err != nil {
		return 0, crossloom.Addr{}, err
	}
	if head[0] != 5 {
		return 0, crossloom.Addr{}, errProtocol
	}
	methods := make([]byte, head[1])
	if _, err := io.ReadFull(r, methods); err != nil {
		return 0, crossloom.Addr{}, err
	}
	method := byte(0xff)
	for _, m := range methods {
		if m == 0 {
			method = 0
		}
	}
	if _, err := c.Write([]byte{5, method}); err != nil || method != 0 {
		return 0, crossloom.Addr{}, errProtocol
	}
	var req [3]byte
	if _, err := io.ReadFull(r, req[:]); err != nil {
		return 0, crossloom.Addr{}, err
	}
	if req[0] != 5 {
		return 0, crossloom.Addr{}, errProtocol
	}
	dest, err := readAddr(r)
	if err != nil {
		if errors.Is(err, errAddressType) {
			writeReply(c, repAddressType, netip.AddrPort{})
		}
		return 0, crossloom.Addr{}, err
	}
	switch req[1] {
	case cmdConnect:
		if !dest.IsValid() {
			writeReply(c, repFailure, netip.AddrPort{})
			return 0, crossloom.Addr{}, errProtocol
		}
	case cmdAssociate:
	default:
		writeReply(c, repCommand, netip.AddrPort{})
		return 0, crossloom.Addr{}, fmt.Errorf("socks: command %d not supported", req[1])
	}
	return req[1], dest, nil
}

var errAddressType = errors.New("socks: address type not supported")

func readAddr(r io.Reader) (crossloom.Addr, error) {
	var t [1]byte
	if _, err := io.ReadFull(r, t[:]); err != nil {
		return crossloom.Addr{}, err
	}
	atyp := t[0]
	var n int
	switch atyp {
	case atypIPv4:
		n = 4
	case atypIPv6:
		n = 16
	case atypDomain:
		if _, err := io.ReadFull(r, t[:]); err != nil {
			return crossloom.Addr{}, err
		}
		n = int(t[0])
		if n == 0 {
			return crossloom.Addr{}, errProtocol
		}
	default:
		return crossloom.Addr{}, errAddressType
	}
	b := make([]byte, n+2)
	if _, err := io.ReadFull(r, b); err != nil {
		return crossloom.Addr{}, err
	}
	return decodeAddr(atyp, b), nil
}

// decodeAddr builds an address; port 0 gives an address with no port,
// which only UDP ASSOCIATE accepts.
func decodeAddr(atyp byte, b []byte) crossloom.Addr {
	host, port := b[:len(b)-2], binary.BigEndian.Uint16(b[len(b)-2:])
	a := crossloom.Addr{Port: port}
	if atyp == atypDomain {
		a.Domain = string(host)
	} else {
		ip, _ := netip.AddrFromSlice(host)
		a.IP = ip.Unmap()
	}
	return a
}

func appendAddr(b []byte, a crossloom.Addr) []byte {
	switch {
	case a.Domain != "":
		b = append(b, atypDomain, byte(len(a.Domain)))
		b = append(b, a.Domain...)
	case a.IP.Is6():
		b = append(b, atypIPv6)
		b = append(b, a.IP.AsSlice()...)
	default:
		ip := a.IP
		if !ip.IsValid() {
			ip = netip.IPv4Unspecified()
		}
		b = append(b, atypIPv4)
		b = append(b, ip.AsSlice()...)
	}
	return binary.BigEndian.AppendUint16(b, a.Port)
}

func writeReply(c net.Conn, rep byte, bound netip.AddrPort) error {
	_, err := c.Write(appendAddr([]byte{5, rep, 0}, crossloom.AddrFromAddrPort(bound)))
	return err
}

func replyCode(err error) byte {
	var ne net.Error
	var dns *net.DNSError
	switch {
	case err == nil:
		return repSucceeded
	case errors.Is(err, crossloom.ErrUnauthorized), errors.Is(err, crossloom.ErrNoRoute), errors.Is(err, crossloom.ErrRejected):
		return repNotAllowed
	case errors.Is(err, syscall.ECONNREFUSED):
		return repRefused
	case errors.Is(err, syscall.ENETUNREACH):
		return repNetworkUnreachable
	case errors.Is(err, syscall.EHOSTUNREACH), errors.As(err, &dns) && dns.IsNotFound:
		return repHostUnreachable
	case errors.Is(err, context.DeadlineExceeded), errors.As(err, &ne) && ne.Timeout():
		return repTTLExpired
	}
	return repFailure
}

// conn is a CONNECT stream. The reply carries no bound address because the
// outbound's local address is not known here; RFC 1928 leaves its meaning
// to the server.
type conn struct {
	*net.TCPConn
	r *bufio.Reader
}

func (c *conn) Read(p []byte) (int, error) { return c.r.Read(p) }

func (c *conn) Reply(err error) error { return writeReply(c.TCPConn, replyCode(err), netip.AddrPort{}) }
