package h2

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/crossloom/crossloom/pkg/crossloom"
	"github.com/crossloom/maquiladora/caddy"
	"github.com/crossloom/maquiladora/haproxy"
	"github.com/crossloom/maquiladora/httpd"
	"github.com/crossloom/maquiladora/nginx"
	"github.com/crossloom/maquiladora/pkg/maquiladora"
)

type webSettings struct {
	Listen string   `json:"listen"`
	Names  []string `json:"names"`
	Cert   string   `json:"cert"`
	Key    string   `json:"key"`
	Root   string   `json:"root"`
	User   string   `json:"user"`
	Dir    string   `json:"dir"`
	Binary string   `json:"binary"`
	Cache  string   `json:"cache"`
}

var configs = map[string]func(maquiladora.Site) (maquiladora.Config, error){
	"nginx": nginxConfig, "haproxy": haproxyConfig, "caddy": caddyConfig, "httpd": httpdConfig,
}

func nginxConfig(s maquiladora.Site) (maquiladora.Config, error) {
	c, err := nginx.Config(s)
	if err != nil {
		return nil, err
	}
	// how much of a request is under way to us
	c.HTTP.Add("client_body_buffer_size", "4m")
	c.HTTP.Add("proxy_buffer_size", "64k")
	c.HTTP.Add("proxy_buffers", "4", "64k")
	c.HTTP.Add("proxy_busy_buffers_size", "128k")
	c.HTTP.Add("http2_chunk_size", "16k")
	// a connection carries any number of streams for any time
	c.HTTP.Add("keepalive_requests", "1000000000")
	c.HTTP.Add("keepalive_time", "365d")
	c.HTTP.Add("http2_max_concurrent_streams", "1024")
	return c, nil
}

func haproxyConfig(s maquiladora.Site) (maquiladora.Config, error) {
	c, err := haproxy.Config(s)
	if err != nil {
		return nil, err
	}
	c.Global.Add("tune.h2.fe.rxbuf", "4m")
	return c, nil
}

func httpdConfig(s maquiladora.Site) (maquiladora.Config, error) {
	c, err := httpd.Config(s)
	if err != nil {
		return nil, err
	}
	c.Main.Add("H2WindowSize", "4194304")
	return c, nil
}

func caddyConfig(s maquiladora.Site) (maquiladora.Config, error) {
	c, err := caddy.Config(s)
	if err != nil {
		return nil, err
	}
	// a stream closed by the client is a warning with all its headers
	return c, c.Set("logging/logs/default/level", "ERROR")
}

// a web server run by us
type server struct {
	kind   string
	site   maquiladora.Site
	runner maquiladora.Runner
	config func(maquiladora.Site) (maquiladora.Config, error)
	tmp    string

	mu      sync.Mutex
	running *maquiladora.Server
	closed  bool
}

func newServer(kind, path string, raw json.RawMessage) (web, error) {
	config, ok := configs[kind]
	if !ok {
		return nil, errors.New("must be nginx, haproxy, caddy, httpd or none")
	}
	var s webSettings
	if err := crossloom.DecodeSettings(raw, &s); err != nil {
		return nil, err
	}
	w := &server{
		kind: kind, config: config,
		site: maquiladora.Site{
			Listen: s.Listen, Names: s.Names, Cert: s.Cert, Key: s.Key, Root: s.Root, User: s.User,
			Routes: []maquiladora.Route{{Path: path, Proto: maquiladora.H2C, Socket: "/h2.sock"}},
		},
		runner: maquiladora.Runner{Dir: s.Dir, Binary: s.Binary, Cache: s.Cache, Log: os.Stderr, Grace: time.Second},
	}
	_, err := config(w.site)
	return w, err
}

func (w *server) listen() (net.Listener, error) {
	dir, err := os.MkdirTemp("", "crossloom-h2-")
	if err != nil {
		return nil, err
	}
	w.tmp = dir
	// the web server gets through to the socket, whose mode protects it
	if err := os.Chmod(dir, 0o711); err != nil {
		return nil, err
	}
	w.site.Routes[0].Socket = filepath.Join(dir, "h2.sock")
	return maquiladora.Listen(w.site.Routes[0].Socket, w.site.User)
}

func (w *server) start() error {
	c, err := w.config(w.site)
	if err != nil {
		return err
	}
	s, err := w.runner.Start(context.Background(), c)
	if err != nil {
		return err
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return s.Close()
	}
	w.running = s
	go w.watch(s)
	return nil
}

// starts the server again if it ends by itself
func (w *server) watch(s *maquiladora.Server) {
	<-s.Done()
	for {
		w.mu.Lock()
		closed := w.closed
		w.mu.Unlock()
		if closed {
			return
		}
		slog.Error("web server ended", "server", w.kind, "err", s.Err())
		time.Sleep(time.Second)
		if err := w.start(); err == nil {
			return
		} else {
			slog.Error("web server does not start", "server", w.kind, "err", err)
		}
	}
}

func (w *server) close() error {
	w.mu.Lock()
	w.closed = true
	s := w.running
	w.mu.Unlock()
	var err error
	if s != nil {
		err = s.Close()
	}
	return errors.Join(err, os.RemoveAll(w.tmp))
}

func (w *server) outlives() bool { return false }
