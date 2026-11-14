package tun

import (
	"bufio"
	"bytes"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"net/http"
	"net/netip"
	"strings"
	"time"
)

// sniffLimit is how much of the stream sniffing may read: the TLS record
// size limit, which covers any ClientHello sent in one record, and any
// reasonable request line and headers.
const sniffLimit = 16 << 10

var errSniffOnly = errors.New("sniff only")

// sniff reads the start of c and returns the domain from a TLS
// ClientHello's server_name or an HTTP/1 Host header, and a connection
// that replays what was read.
func sniff(c net.Conn, timeout time.Duration) (net.Conn, string) {
	_ = c.SetReadDeadline(time.Now().Add(timeout))
	defer c.SetReadDeadline(time.Time{})
	var seen bytes.Buffer
	r := bufio.NewReaderSize(io.TeeReader(io.LimitReader(c, sniffLimit), &seen), sniffLimit)
	domain := sniffName(r)
	return &replayConn{Conn: c, prefix: seen.Bytes()}, domain
}

func sniffName(r *bufio.Reader) string {
	b, err := r.Peek(1)
	if err != nil {
		return ""
	}
	if b[0] == 22 { // TLS handshake record
		var name string
		cfg := &tls.Config{GetConfigForClient: func(hello *tls.ClientHelloInfo) (*tls.Config, error) {
			name = hello.ServerName
			return nil, errSniffOnly
		}}
		_ = tls.Server(readOnly{r}, cfg).Handshake()
		return hostName(name)
	}
	if b[0] < 'A' || b[0] > 'Z' {
		return ""
	}
	req, err := http.ReadRequest(r)
	if err != nil {
		return ""
	}
	host := req.Host
	if h, _, err := net.SplitHostPort(host); err == nil {
		host = h
	}
	return hostName(host)
}

// hostName returns a lowercase DNS name, or "" for IP literals and
// malformed names.
func hostName(name string) string {
	name = strings.TrimSuffix(name, ".")
	if name == "" || len(name) > 253 {
		return ""
	}
	if _, err := netip.ParseAddr(strings.Trim(name, "[]")); err == nil {
		return ""
	}
	for label := range strings.SplitSeq(name, ".") {
		if label == "" || len(label) > 63 {
			return ""
		}
	}
	return strings.ToLower(name)
}

// readOnly lets crypto/tls parse a ClientHello without answering it.
type readOnly struct{ r io.Reader }

func (c readOnly) Read(p []byte) (int, error)     { return c.r.Read(p) }
func (readOnly) Write(p []byte) (int, error)      { return 0, errSniffOnly }
func (readOnly) Close() error                     { return nil }
func (readOnly) LocalAddr() net.Addr              { return nil }
func (readOnly) RemoteAddr() net.Addr             { return nil }
func (readOnly) SetDeadline(time.Time) error      { return nil }
func (readOnly) SetReadDeadline(time.Time) error  { return nil }
func (readOnly) SetWriteDeadline(time.Time) error { return nil }

// replayConn returns prefix before reading from Conn.
type replayConn struct {
	net.Conn
	prefix []byte
}

func (c *replayConn) Read(p []byte) (int, error) {
	if len(c.prefix) > 0 {
		n := copy(p, c.prefix)
		c.prefix = c.prefix[n:]
		return n, nil
	}
	return c.Conn.Read(p)
}

func (c *replayConn) CloseWrite() error {
	if cw, ok := c.Conn.(interface{ CloseWrite() error }); ok {
		return cw.CloseWrite()
	}
	return nil
}
