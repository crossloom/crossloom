// Package socks implements a SOCKS server on one port: SOCKS5 (RFC 1928)
// with CONNECT and UDP ASSOCIATE, username/password authentication
// (RFC 1929), and SOCKS4 and SOCKS4a with CONNECT. BIND is answered with
// "command not supported" in SOCKS5 and "rejected" in SOCKS4.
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
	"slices"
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
	// Auth requires credentials and uses them as the user key: the
	// password in SOCKS5, the user ID in SOCKS4. Without it no credentials
	// are asked for and SOCKS4 user IDs are ignored.
	Auth bool `json:"auth"`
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
	m := &crossloom.Metadata{Source: unmap(c.RemoteAddr().(*net.TCPAddr).AddrPort())}
	ver, err := r.ReadByte()
	if err != nil {
		c.Close()
		return
	}
	var cmd byte
	switch ver {
	case 5:
		cmd, err = in.handshake5(c, r, m)
	case 4:
		cmd, err = in.handshake4(c, r, m)
	default:
		err = errProtocol
	}
	if err != nil {
		c.Close()
		return
	}
	_ = c.SetDeadline(time.Time{})
	switch {
	case ver == 4:
		h.HandleTCP(ctx, &conn4{conn{TCPConn: c, r: r}}, m)
	case cmd == cmdConnect:
		h.HandleTCP(ctx, &conn{TCPConn: c, r: r}, m)
	case cmd == cmdAssociate:
		associate(ctx, c, r, m.Dest, m, h)
	}
}

func unmap(ap netip.AddrPort) netip.AddrPort {
	return netip.AddrPortFrom(ap.Addr().Unmap(), ap.Port())
}

// handshake5 negotiates a method and reads the request, after the
// version byte. It answers errors itself.
func (in *inbound) handshake5(c net.Conn, r *bufio.Reader, m *crossloom.Metadata) (byte, error) {
	n, err := r.ReadByte()
	if err != nil {
		return 0, err
	}
	methods := make([]byte, n)
	if _, err := io.ReadFull(r, methods); err != nil {
		return 0, err
	}
	want := byte(0)
	if in.Auth {
		want = 2
	}
	method := byte(0xff)
	if slices.Contains(methods, want) {
		method = want
	}
	if _, err := c.Write([]byte{5, method}); err != nil || method == 0xff {
		return 0, errProtocol
	}
	if method == 2 {
		if m.Key, err = userPass(c, r); err != nil {
			return 0, err
		}
	}
	var req [3]byte
	if _, err := io.ReadFull(r, req[:]); err != nil {
		return 0, err
	}
	if req[0] != 5 {
		return 0, errProtocol
	}
	dest, err := readAddr(r)
	if err != nil {
		if errors.Is(err, errAddressType) {
			writeReply(c, repAddressType, netip.AddrPort{})
		}
		return 0, err
	}
	switch req[1] {
	case cmdConnect:
		if !dest.IsValid() {
			writeReply(c, repFailure, netip.AddrPort{})
			return 0, errProtocol
		}
	case cmdAssociate:
	default:
		writeReply(c, repCommand, netip.AddrPort{})
		return 0, fmt.Errorf("socks: command %d not supported", req[1])
	}
	m.Dest = dest
	return req[1], nil
}

// userPass runs RFC 1929 and returns the password. Whether the password
// is a known key is decided by the core; the sub-negotiation itself
// always succeeds once it is well formed.
func userPass(c net.Conn, r *bufio.Reader) (string, error) {
	var b [2]byte
	if _, err := io.ReadFull(r, b[:]); err != nil {
		return "", err
	}
	if b[0] != 1 {
		return "", errProtocol
	}
	if _, err := r.Discard(int(b[1])); err != nil { // username is not used
		return "", err
	}
	plen, err := r.ReadByte()
	if err != nil {
		return "", err
	}
	pass := make([]byte, plen)
	if _, err := io.ReadFull(r, pass); err != nil {
		return "", err
	}
	if plen == 0 {
		c.Write([]byte{1, 1})
		return "", errProtocol
	}
	if _, err := c.Write([]byte{1, 0}); err != nil {
		return "", err
	}
	return string(pass), nil
}

const (
	rep4Granted  = 90
	rep4Rejected = 91
)

// handshake4 reads a SOCKS4 or SOCKS4a request after the version byte.
func (in *inbound) handshake4(c net.Conn, r *bufio.Reader, m *crossloom.Metadata) (byte, error) {
	var b [7]byte
	if _, err := io.ReadFull(r, b[:]); err != nil {
		return 0, err
	}
	cmd, port := b[0], binary.BigEndian.Uint16(b[1:3])
	ip := netip.AddrFrom4([4]byte(b[3:7]))
	user, err := readNul(r)
	if err != nil {
		return 0, err
	}
	dest := crossloom.Addr{IP: ip, Port: port}
	// SOCKS4a: 0.0.0.x with x != 0 means a domain follows.
	if b[3] == 0 && b[4] == 0 && b[5] == 0 && b[6] != 0 {
		domain, err := readNul(r)
		if err != nil {
			return 0, err
		}
		dest = crossloom.Addr{Domain: domain, Port: port}
	}
	if cmd != cmdConnect || !dest.IsValid() || len(dest.Domain) > 255 {
		writeReply4(c, rep4Rejected)
		return 0, errProtocol
	}
	if in.Auth {
		if user == "" {
			writeReply4(c, rep4Rejected)
			return 0, errProtocol
		}
		m.Key = user
	}
	m.Dest = dest
	return cmd, nil
}

func readNul(r *bufio.Reader) (string, error) {
	b, err := r.ReadSlice(0)
	if err != nil {
		return "", err
	}
	return string(b[:len(b)-1]), nil
}

func writeReply4(c net.Conn, rep byte) error {
	_, err := c.Write([]byte{0, rep, 0, 0, 0, 0, 0, 0})
	return err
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

func (c *conn) UnwrapRead() net.Conn {
	if c.r.Buffered() > 0 {
		return nil
	}
	return c.TCPConn
}

func (c *conn) UnwrapWrite() net.Conn { return c.TCPConn }

func (c *conn) Reply(err error) error { return writeReply(c.TCPConn, replyCode(err), netip.AddrPort{}) }

// conn4 is a SOCKS4 CONNECT stream. SOCKS4 has a single failure code.
type conn4 struct{ conn }

func (c *conn4) Reply(err error) error {
	if err != nil {
		return writeReply4(c.TCPConn, rep4Rejected)
	}
	return writeReply4(c.TCPConn, rep4Granted)
}
