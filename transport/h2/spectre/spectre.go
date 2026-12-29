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
	header http.Header
	*pool.Pool

	mu    sync.Mutex
	fetch *fetch
}

func New(t h2.Target, raw json.RawMessage) (crossloom.Dialer, error) {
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
	d.header = http.Header{
		"Accept":          {"*/*"},
		"Accept-Encoding": {"gzip, deflate, br, zstd"},
		"Accept-Language": {"en-US,en;q=0.9"},
		"Content-Type":    {"application/octet-stream"},
		"Origin":          {site},
		"Referer":         {site + "/"},
		"Sec-Fetch-Dest":  {"empty"},
		"Sec-Fetch-Mode":  {"cors"},
		"Sec-Fetch-Site":  {"same-origin"},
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

	mu    sync.Mutex
	first spectre.Stream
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
	if c.first, err = c.Client.Open(ctx, d.header); err != nil {
		c.Client.Close()
		return nil, err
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

func (c *conn) Open(ctx context.Context) (pool.Stream, error) {
	c.mu.Lock()
	s := c.first
	c.first = nil
	c.mu.Unlock()
	if s != nil {
		return s, nil
	}
	s, err := c.Client.Open(ctx, c.d.header)
	if err != nil && ctx.Err() == nil {
		return nil, fmt.Errorf("%w: %w", pool.ErrRetired, err)
	}
	return s, err
}
