// http/1.1 proxy (rfc 9110, rfc 9112): connect tunnels and absolute-form
// forwarding, upgrades included. every upstream connection goes through the
// core as tcp. closing ends the listener and forwarded connections; tunnels
// already in the core go on
package http

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httputil"
	"net/netip"
	"strings"
	"sync"
	"time"

	"github.com/crossloom/crossloom/pkg/crossloom"
)

func init() { crossloom.RegisterInbound("http", New) }

type settings struct {
	Listen string `json:"listen"`
	// bounds reading request headers; 0 waits forever
	HandshakeTimeout crossloom.Duration `json:"handshake_timeout"`
	// require basic proxy-authorization; the password is the user key
	Auth bool `json:"auth"`
}

type inbound struct {
	settings
	ctx   context.Context
	h     crossloom.Handler
	srv   *http.Server
	proxy *httputil.ReverseProxy
	conns sync.Map // net.Conn -> *client
	wg    sync.WaitGroup
}

// one accepted connection with its own upstream pool: clients never share an
// upstream connection
type client struct {
	src netip.AddrPort
	tr  *http.Transport
}

type (
	clientKey  struct{}
	requestKey struct{}
)

// what a dial needs from the request that caused it
type request struct {
	src netip.AddrPort
	key string
}

var discard = log.New(io.Discard, "", 0)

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
	in.ctx, in.h = ctx, h
	in.proxy = &httputil.ReverseProxy{
		// rfc 9110 7.6.3: a proxy adds itself to via in both
		// directions
		Rewrite: func(pr *httputil.ProxyRequest) {
			pr.Out.Header.Add("Via", "1.1 crossloom")
		},
		Transport: roundTripper{},
		ModifyResponse: func(r *http.Response) error {
			r.Header.Add("Via", "1.1 crossloom")
			return nil
		},
		ErrorHandler: func(w http.ResponseWriter, _ *http.Request, err error) {
			writeStatus(w, statusOf(err))
		},
		ErrorLog: discard,
	}
	in.srv = &http.Server{
		Handler:           in,
		ReadHeaderTimeout: time.Duration(in.HandshakeTimeout),
		ErrorLog:          discard,
		ConnContext: func(ctx context.Context, c net.Conn) context.Context {
			ap := c.RemoteAddr().(*net.TCPAddr).AddrPort()
			cl := &client{
				src: netip.AddrPortFrom(ap.Addr().Unmap(), ap.Port()),
				tr:  &http.Transport{DialContext: in.dial, DisableCompression: true},
			}
			in.conns.Store(c, cl)
			return context.WithValue(ctx, clientKey{}, cl)
		},
		ConnState: func(c net.Conn, s http.ConnState) {
			if s == http.StateClosed || s == http.StateHijacked {
				if v, ok := in.conns.LoadAndDelete(c); ok {
					v.(*client).tr.CloseIdleConnections()
				}
			}
		},
	}
	in.wg.Go(func() { _ = in.srv.Serve(ln) })
	return nil
}

func (in *inbound) Close() error {
	if in.srv == nil {
		return nil
	}
	err := in.srv.Close()
	in.wg.Wait()
	in.conns.Range(func(_, v any) bool {
		v.(*client).tr.CloseIdleConnections()
		return true
	})
	return err
}

// sends a request through the pool of the client connection it came on
type roundTripper struct{}

func (roundTripper) RoundTrip(r *http.Request) (*http.Response, error) {
	c, ok := r.Context().Value(clientKey{}).(*client)
	if !ok {
		return nil, errors.New("http: request without a client connection")
	}
	return c.tr.RoundTrip(r)
}

func (in *inbound) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	var key string
	if in.Auth {
		var ok bool
		if key, ok = credentials(r); !ok {
			writeStatus(w, http.StatusProxyAuthRequired)
			return
		}
	}
	if r.Method == http.MethodConnect {
		in.connect(w, r, key)
		return
	}
	// a proxy request carries its target in absolute-form
	if !r.URL.IsAbs() || r.URL.Scheme != "http" || r.URL.Host == "" {
		writeStatus(w, http.StatusBadRequest)
		return
	}
	c := r.Context().Value(clientKey{}).(*client)
	ctx := context.WithValue(r.Context(), requestKey{}, request{src: c.src, key: key})
	in.proxy.ServeHTTP(w, r.WithContext(ctx))
}

// the password from basic proxy-authorization
func credentials(r *http.Request) (string, bool) {
	scheme, value, ok := strings.Cut(r.Header.Get("Proxy-Authorization"), " ")
	if !ok || !strings.EqualFold(scheme, "Basic") {
		return "", false
	}
	probe := http.Request{Header: http.Header{"Authorization": {"Basic " + strings.TrimSpace(value)}}}
	_, pass, ok := probe.BasicAuth()
	return pass, ok && pass != ""
}

// an upstream connection through the core; returns once the outbound connected
// or failed
func (in *inbound) dial(ctx context.Context, _, addr string) (net.Conn, error) {
	dest, err := crossloom.ParseAddr(addr)
	if err != nil {
		return nil, err
	}
	req, _ := ctx.Value(requestKey{}).(request)
	near, far := net.Pipe()
	result := make(chan error, 1)
	m := &crossloom.Metadata{Source: req.src, Dest: dest, Key: req.key}
	// the connection outlives the request that opened it: it runs under
	// the context of the inbound
	go in.h.HandleTCP(in.ctx, &pipeConn{Conn: far, result: result}, m)
	select {
	case err := <-result:
		if err != nil {
			near.Close()
			return nil, err
		}
		return near, nil
	case <-ctx.Done():
		near.Close()
		return nil, ctx.Err()
	}
}

type pipeConn struct {
	net.Conn
	result chan error
	once   sync.Once
}

func (c *pipeConn) Reply(err error) error {
	c.once.Do(func() { c.result <- err })
	return nil
}

func (in *inbound) connect(w http.ResponseWriter, r *http.Request, key string) {
	// rfc 9110 9.3.6: authority-form target, no content
	dest, err := crossloom.ParseAddr(r.Host)
	if err != nil || r.ContentLength > 0 || len(r.TransferEncoding) != 0 {
		writeStatus(w, http.StatusBadRequest)
		return
	}
	c, rw, err := http.NewResponseController(w).Hijack()
	if err != nil {
		writeStatus(w, http.StatusInternalServerError)
		return
	}
	_ = c.SetDeadline(time.Time{})
	ap := c.RemoteAddr().(*net.TCPAddr).AddrPort()
	m := &crossloom.Metadata{Source: netip.AddrPortFrom(ap.Addr().Unmap(), ap.Port()), Dest: dest, Key: key}
	in.h.HandleTCP(in.ctx, &tunnel{TCPConn: c.(*net.TCPConn), r: rw.Reader}, m)
}

// a hijacked connect connection; r may hold bytes the client sent after the
// request
type tunnel struct {
	*net.TCPConn
	r *bufio.Reader
}

func (c *tunnel) Read(p []byte) (int, error) { return c.r.Read(p) }

func (c *tunnel) UnwrapRead() net.Conn {
	if c.r.Buffered() > 0 {
		return nil
	}
	return c.TCPConn
}

func (c *tunnel) UnwrapWrite() net.Conn { return c.TCPConn }

func (c *tunnel) Reply(err error) error {
	if err == nil {
		_, err := io.WriteString(c.TCPConn, "HTTP/1.1 200 Connection Established\r\n\r\n")
		return err
	}
	code := statusOf(err)
	extra := ""
	if code == http.StatusProxyAuthRequired {
		extra = "Proxy-Authenticate: Basic realm=\"crossloom\"\r\n"
	}
	_, werr := fmt.Fprintf(c.TCPConn, "HTTP/1.1 %d %s\r\n%sConnection: close\r\nContent-Length: 0\r\n\r\n", code, http.StatusText(code), extra)
	return werr
}

func statusOf(err error) int {
	var ne net.Error
	switch {
	case errors.Is(err, crossloom.ErrUnauthorized):
		return http.StatusProxyAuthRequired
	case errors.Is(err, crossloom.ErrNoRoute), errors.Is(err, crossloom.ErrRejected):
		return http.StatusForbidden
	case errors.Is(err, context.DeadlineExceeded), errors.As(err, &ne) && ne.Timeout():
		return http.StatusGatewayTimeout
	}
	return http.StatusBadGateway
}

func writeStatus(w http.ResponseWriter, code int) {
	if code == http.StatusProxyAuthRequired {
		w.Header().Set("Proxy-Authenticate", `Basic realm="crossloom"`)
	}
	w.Header().Set("Content-Length", "0")
	w.WriteHeader(code)
}
