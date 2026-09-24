// Package http implements an HTTP/1.1 tunnel proxy: CONNECT requests in
// authority-form (RFC 9110 section 9.3.6). Every other method is answered
// with 501 Not Implemented, because forwarding requests correctly needs a
// full HTTP proxy, which this is not; clients should use CONNECT for plain
// HTTP as well (curl --proxytunnel).
//
// Closing the inbound stops accepting; connections already handed to the
// core continue.
package http

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"sync"
	"time"

	"github.com/crossloom/crossloom/pkg/crossloom"
)

func init() { crossloom.RegisterInbound("http", New) }

type settings struct {
	Listen string `json:"listen"`
	// HandshakeTimeout bounds reading the request. Zero waits forever.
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
		return nil, errors.New("http: listen must be host:port")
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

func status(w io.Writer, code int) error {
	_, err := fmt.Fprintf(w, "HTTP/1.1 %d %s\r\nConnection: close\r\nContent-Length: 0\r\n\r\n", code, http.StatusText(code))
	return err
}

func (in *inbound) serve(ctx context.Context, c *net.TCPConn, h crossloom.Handler) {
	if in.HandshakeTimeout > 0 {
		_ = c.SetDeadline(time.Now().Add(time.Duration(in.HandshakeTimeout)))
	}
	r := bufio.NewReader(c)
	req, err := http.ReadRequest(r)
	if err != nil {
		_ = status(c, http.StatusBadRequest)
		c.Close()
		return
	}
	if req.Method != http.MethodConnect {
		_ = status(c, http.StatusNotImplemented)
		c.Close()
		return
	}
	// RFC 9110: the target is authority-form, host and port, and a
	// CONNECT request has no content.
	dest, err := crossloom.ParseAddr(req.RequestURI)
	if err != nil || req.ContentLength > 0 || len(req.TransferEncoding) != 0 {
		_ = status(c, http.StatusBadRequest)
		c.Close()
		return
	}
	_ = c.SetDeadline(time.Time{})
	src := c.RemoteAddr().(*net.TCPAddr).AddrPort()
	m := &crossloom.Metadata{Source: netip.AddrPortFrom(src.Addr().Unmap(), src.Port()), Dest: dest}
	h.HandleTCP(ctx, &conn{TCPConn: c, r: r}, m)
}

type conn struct {
	*net.TCPConn
	r *bufio.Reader
}

func (c *conn) Read(p []byte) (int, error) { return c.r.Read(p) }

func (c *conn) Reply(err error) error {
	var ne net.Error
	switch {
	case err == nil:
		_, err := io.WriteString(c.TCPConn, "HTTP/1.1 200 Connection Established\r\n\r\n")
		return err
	case errors.Is(err, crossloom.ErrUnauthorized), errors.Is(err, crossloom.ErrNoRoute), errors.Is(err, crossloom.ErrRejected):
		return status(c.TCPConn, http.StatusForbidden)
	case errors.Is(err, context.DeadlineExceeded), errors.As(err, &ne) && ne.Timeout():
		return status(c.TCPConn, http.StatusGatewayTimeout)
	}
	return status(c.TCPConn, http.StatusBadGateway)
}
