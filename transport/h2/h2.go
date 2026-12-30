// a stream is a post request over http/2, with the request and the response
// open at the same time. a web server has the tls port and shows a site, and
// passes one path to us
package h2

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/url"

	"github.com/crossloom/crossloom/pkg/crossloom"
	"github.com/crossloom/crossloom/transport/internal/shape"
)

func init() {
	crossloom.RegisterTransport("h2", crossloom.TransportFactories{Dialer: newDialer, Listener: newListener})
}

// Target is where a client sends its requests
type Target struct {
	URL *url.URL
	// host:port to connect to instead of the host of the url, may be empty
	Address string
}

// Request is what a client sends
type Request struct {
	Method string
	Path   string // with the query
	// lowercase names. those the browser sends too are replaced, empty ones
	// are left out
	Header map[string]string
	// of the body, 0 without one, -1 if it is not known
	Length int64
}

// StatusError is an answer that is not 200
type StatusError string

func (e StatusError) Error() string { return "h2: server answered with status " + string(e) }

// ErrRefused is of a request the server has not looked at, as when it retires
// the connection. it can be sent again
var ErrRefused = errors.New("h2: server is closing the connection")

// EncodingError is an answer that was compressed on the way
type EncodingError string

func (e EncodingError) Error() string {
	return "h2: the answer has content-encoding " + string(e) + ", ask for none with accept-encoding"
}

// Stream is a request being sent and its answer being read. Close gives up what
// is not finished
type Stream interface {
	net.Conn
	CloseWrite() error
}

// Client has the tls and http/2 of a browser
type Client interface {
	// Request does not wait for the answer
	Request(context.Context, *Request) (Stream, error)
	Close() error
}

type ClientFactory func(Target, json.RawMessage) (Client, error)

var clients = map[string]ClientFactory{}

// RegisterClient is called from init()
func RegisterClient(name string, f ClientFactory) { clients[name] = f }

type clientSettings struct {
	URL     string         `json:"url"`
	Address string         `json:"address"`
	Client  crossloom.Spec `json:"client"`
	Shape   crossloom.Spec `json:"shape"`

	Requests crossloom.Spec `json:"requests"`
	Down     *way           `json:"down"`
}

// another way to the server, for down requests
type way struct {
	URL     string         `json:"url"`
	Address string         `json:"address"`
	Client  crossloom.Spec `json:"client"`
}

type dialer struct {
	crossloom.Dialer
	shape *shape.Shape
}

// a stream is one request
type wholeDialer struct {
	Client
	message *Message
	base    string
}

func (d *wholeDialer) Dial(ctx context.Context) (net.Conn, error) {
	return d.Request(ctx, d.message.request(d.base, nil, -1))
}

// one of the two is nil
func parseRequests(s crossloom.Spec, base string) (*Message, *split, error) {
	switch s.Type {
	case "", "stream":
		m := &Message{Method: "POST"}
		if err := crossloom.DecodeSettings(s.Settings, m); err != nil {
			return nil, nil, err
		}
		if bodiless(m.Method) {
			return nil, nil, fmt.Errorf("%s has no body for a stream", m.Method)
		}
		return m, nil, m.compile()
	case "split":
		c, err := parseSplit(s.Settings)
		if err == nil {
			err = c.fits(base)
		}
		return nil, c, err
	}
	return nil, nil, errors.New("type must be stream or split")
}

func newClient(w way) (Client, string, error) {
	u, err := url.Parse(w.URL)
	if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.Path == "" || u.Fragment != "" || u.User != nil || u.RawQuery != "" {
		return nil, "", errors.New("url must be https://host/path")
	}
	if w.Address != "" {
		if _, _, err := net.SplitHostPort(w.Address); err != nil {
			return nil, "", errors.New("address must be host:port")
		}
	}
	f, ok := clients[w.Client.Type]
	if !ok {
		return nil, "", fmt.Errorf("no client %q in this binary", w.Client.Type)
	}
	c, err := f(Target{URL: u, Address: w.Address}, w.Client.Settings)
	if err != nil {
		return nil, "", fmt.Errorf("%s: %w", w.Client.Type, err)
	}
	return c, u.EscapedPath(), nil
}

func (d *dialer) Dial(ctx context.Context) (net.Conn, error) {
	return d.shape.Client(d.Dialer.Dial(ctx))
}

func newDialer(raw json.RawMessage) (crossloom.Dialer, error) {
	var s clientSettings
	if err := crossloom.DecodeSettings(raw, &s); err != nil {
		return nil, err
	}
	sh, err := shape.New(s.Shape)
	if err != nil {
		return nil, fmt.Errorf("h2: %w", err)
	}
	up, base, err := newClient(way{s.URL, s.Address, s.Client})
	if err != nil {
		return nil, fmt.Errorf("h2: %w", err)
	}
	whole, split, err := parseRequests(s.Requests, base)
	if err != nil {
		return nil, fmt.Errorf("h2: requests: %w", err)
	}
	if split == nil {
		if s.Down != nil {
			return nil, errors.New("h2: down is for split requests")
		}
		return &dialer{&wholeDialer{up, whole, base}, sh}, nil
	}
	d := &splitDialer{split: split, up: up, down: up, upBase: base, downBase: base}
	if s.Down != nil {
		if d.down, d.downBase, err = newClient(*s.Down); err == nil {
			err = split.fits(d.downBase)
		}
		if err != nil {
			return nil, fmt.Errorf("h2: down: %w", err)
		}
	}
	return &dialer{d, sh}, nil
}
