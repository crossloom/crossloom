// client of the h2 transport on the network stack of a browser, see
// spectre(3)
package spectre

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/crossloom/spectre/cronet"
	"github.com/crossloom/spectre/pkg/spectre"

	"github.com/crossloom/crossloom/pkg/crossloom"
	"github.com/crossloom/crossloom/transport/h2"
	"github.com/crossloom/crossloom/transport/internal/pool"
)

func init() { h2.RegisterClient("spectre", New) }

// those of chrome
const (
	streamWindow = 6 << 20
	connWindow   = 15 << 20
)

type settings struct {
	Browser string `json:"browser"`
	Library string `json:"library"`
	Cache   string `json:"cache"`
	CA      string `json:"ca"`
	pool.Settings
}

type dialer struct {
	settings
	h2.Target
	roots  []byte
	header map[string]string
	*pool.Pool

	mu    sync.Mutex
	fetch *fetch
	asked []*ask // by those who wait for a connection
}

func New(t h2.Target, raw json.RawMessage) (h2.Client, error) {
	d := &dialer{Target: t}
	if err := crossloom.DecodeSettings(raw, &d.settings); err != nil {
		return nil, err
	}
	if d.Browser != "chromium" {
		return nil, errors.New("browser must be chromium")
	}
	if err := d.Settings.Check(); err != nil {
		return nil, err
	}
	if d.CA != "" {
		var err error
		if d.roots, err = os.ReadFile(d.CA); err != nil {
			return nil, err
		}
	}
	site := "https://" + t.URL.Host
	d.header = map[string]string{
		"accept":          "*/*",
		"accept-encoding": "gzip, deflate, br, zstd",
		"accept-language": "en-US,en;q=0.9",
		"content-type":    "application/octet-stream",
		"origin":          site,
		"referer":         site + "/",
		"sec-fetch-dest":  "empty",
		"sec-fetch-mode":  "cors",
		"sec-fetch-site":  "same-origin",
	}
	d.Pool = pool.New(d.Settings, d.connect)
	return d, nil
}

func userAgent() string {
	major, _, _ := strings.Cut(cronet.Version(), ".")
	return "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/" + major + ".0.0.0 Safari/537.36"
}

// a client of spectre connects with its first stream, and again when the
// connection is lost. here each has one connection only, the pool counts them
type conn struct {
	*cronet.Client
	d      *dialer
	dialed atomic.Bool
	done   chan struct{}
	lost   func()
}

// a request that is to be sent. the first of a connection is made with it,
// before the pool gives the connection to anyone
type ask struct {
	r *h2.Request
	c *conn // that takes it

	s    spectre.Stream
	done bool // it has another connection, or nobody wants it
}

func (d *dialer) Request(ctx context.Context, r *h2.Request) (h2.Stream, error) {
	a := &ask{r: r}
	d.mu.Lock()
	d.asked = append(d.asked, a)
	d.mu.Unlock()
	defer d.drop(a)
	return d.Do(ctx, func(pc pool.Conn) (pool.Stream, error) {
		c := pc.(*conn)
		d.mu.Lock()
		if a.c == c && a.s != nil {
			s := a.s
			a.s = nil
			d.mu.Unlock()
			return &stream{Stream: s}, nil
		}
		d.mu.Unlock()
		d.drop(a)
		s, err := c.send(ctx, r)
		if err != nil {
			if ctx.Err() == nil {
				err = fmt.Errorf("%w: %w", pool.ErrRetired, err)
			}
			return nil, err
		}
		return &stream{Stream: s}, nil
	})
}

func (d *dialer) drop(a *ask) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.asked = slices.DeleteFunc(d.asked, func(o *ask) bool { return o == a })
	a.done = true
	if a.s != nil {
		a.s.Close()
		a.s = nil
	}
}

func (c *conn) send(ctx context.Context, r *h2.Request) (spectre.Stream, error) {
	q := spectre.Request{Method: r.Method, Path: r.Path, Header: http.Header{}, NoBody: r.Length == 0}
	for name, value := range c.d.header {
		q.Header.Set(name, value)
	}
	if r.Length == 0 {
		q.Header.Del("content-type")
		if r.Method == "GET" || r.Method == "HEAD" {
			q.Header.Del("origin")
		}
	}
	if r.Length > 0 || r.Length == 0 && q.Header.Get("origin") != "" {
		q.Header.Set("content-length", strconv.FormatInt(r.Length, 10))
	}
	for name, value := range r.Header {
		if q.Header.Del(name); value != "" {
			q.Header.Set(name, value)
		}
	}
	return c.Client.Do(ctx, q)
}

type stream struct {
	spectre.Stream
	checked bool
}

func (s *stream) Read(p []byte) (int, error) {
	if !s.checked {
		h, err := s.Response()
		if err != nil {
			var e *spectre.StatusError
			if errors.As(err, &e) {
				err = h2.StatusError(strconv.Itoa(e.Status))
			}
			if errors.Is(err, spectre.ErrRefused) {
				err = h2.ErrRefused
			}
			return 0, err
		}
		if e := h.Get("Content-Encoding"); e != "" && e != "identity" {
			return 0, h2.EncodingError(e)
		}
		s.checked = true
	}
	return s.Stream.Read(p)
}

func (d *dialer) connect(ctx context.Context) (pool.Conn, error) {
	lib, err := d.library(ctx)
	if err != nil {
		return nil, err
	}
	c := &conn{d: d, done: make(chan struct{})}
	c.lost = sync.OnceFunc(func() { close(c.done) })
	c.Client, err = cronet.New(spectre.Config{
		Library: lib, URL: d.URL.String(), Dial: c.dial, RootCAs: d.roots, UserAgent: userAgent(),
		StreamWindow: streamWindow, ConnWindow: connWindow,
	})
	if err != nil {
		return nil, err
	}
	d.mu.Lock()
	i := slices.IndexFunc(d.asked, func(a *ask) bool { return a.c == nil })
	if i < 0 { // the pool grows. it connects with the next request
		d.mu.Unlock()
		return c, nil
	}
	a := d.asked[i]
	a.c = c
	d.mu.Unlock()
	s, err := c.send(ctx, a.r)
	d.mu.Lock()
	defer d.mu.Unlock()
	if err != nil {
		a.c = nil
		go c.Client.Close()
		return nil, err
	}
	if a.done {
		go s.Close()
	} else {
		a.s = s
	}
	return c, nil
}

// a download of the library
type fetch struct {
	done chan struct{}
	lib  string
	err  error
}

// the library, downloaded once. a handshake does not wait longer than ctx, and
// the download goes on for the next one
func (d *dialer) library(ctx context.Context) (string, error) {
	if d.Library != "" {
		return d.Library, nil
	}
	d.mu.Lock()
	f := d.fetch
	if f == nil {
		f = &fetch{done: make(chan struct{})}
		d.fetch = f
		go func() {
			f.lib, f.err = cronet.Fetch(context.Background(), d.Cache)
			if f.err != nil {
				d.mu.Lock()
				d.fetch = nil
				d.mu.Unlock()
			}
			close(f.done)
		}()
	}
	d.mu.Unlock()
	select {
	case <-f.done:
		return f.lib, f.err
	case <-ctx.Done():
		return "", fmt.Errorf("downloading the library: %w", ctx.Err())
	}
}

var errDialed = errors.New("one connection only")

func (c *conn) dial(ctx context.Context, network, addr string) (net.Conn, error) {
	if c.dialed.Swap(true) {
		return nil, errDialed
	}
	if c.d.Address != "" {
		addr = c.d.Address
	}
	nc, err := (&net.Dialer{KeepAlive: -1}).DialContext(ctx, network, addr)
	if err != nil {
		return nil, err
	}
	return &watched{nc.(*net.TCPConn), c.lost}, nil
}

// tells when the browser closes the connection
type watched struct {
	*net.TCPConn
	closed func()
}

func (w *watched) Close() error {
	w.closed()
	return w.TCPConn.Close()
}

func (c *conn) Done() <-chan struct{} { return c.done }

func (c *conn) Open(context.Context) (pool.Stream, error) { return nil, errors.ErrUnsupported }
