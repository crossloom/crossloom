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

// ClientFactory makes the client side: something that has the tls and http/2
// of a browser
type ClientFactory func(Target, json.RawMessage) (crossloom.Dialer, error)

var clients = map[string]ClientFactory{}

// RegisterClient is called from init()
func RegisterClient(name string, f ClientFactory) { clients[name] = f }

type clientSettings struct {
	URL     string         `json:"url"`
	Address string         `json:"address"`
	Client  crossloom.Spec `json:"client"`
	Shape   crossloom.Spec `json:"shape"`
}

type dialer struct {
	crossloom.Dialer
	shape *shape.Shape
}

func (d *dialer) Dial(ctx context.Context) (net.Conn, error) {
	return d.shape.Client(d.Dialer.Dial(ctx))
}

func newDialer(raw json.RawMessage) (crossloom.Dialer, error) {
	var s clientSettings
	if err := crossloom.DecodeSettings(raw, &s); err != nil {
		return nil, err
	}
	u, err := url.Parse(s.URL)
	if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.Path == "" || u.Fragment != "" || u.User != nil {
		return nil, errors.New("h2: url must be https://host/path")
	}
	if s.Address != "" {
		if _, _, err := net.SplitHostPort(s.Address); err != nil {
			return nil, errors.New("h2: address must be host:port")
		}
	}
	sh, err := shape.New(s.Shape)
	if err != nil {
		return nil, fmt.Errorf("h2: %w", err)
	}
	f, ok := clients[s.Client.Type]
	if !ok {
		return nil, fmt.Errorf("h2: no client %q in this binary", s.Client.Type)
	}
	d, err := f(Target{URL: u, Address: s.Address}, s.Client.Settings)
	if err != nil {
		return nil, fmt.Errorf("h2: %s: %w", s.Client.Type, err)
	}
	return &dialer{d, sh}, nil
}
