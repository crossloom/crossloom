// Package mock is the reference transport: a plain TCP connection with no
// encryption and no disguise. It exists to run and debug the core and to
// show what a transport has to provide; do not expose it to a network you
// do not control.
package mock

import (
	"context"
	"encoding/json"
	"errors"
	"net"

	"github.com/crossloom/crossloom/pkg/crossloom"
)

func init() {
	crossloom.RegisterTransport("mock", crossloom.TransportFactories{Dialer: newDialer, Listener: newListener})
}

type dialer struct {
	Address string `json:"address"`
	d       net.Dialer
}

func newDialer(raw json.RawMessage) (crossloom.Dialer, error) {
	d := &dialer{}
	if err := crossloom.DecodeSettings(raw, d); err != nil {
		return nil, err
	}
	if _, _, err := net.SplitHostPort(d.Address); err != nil {
		return nil, errors.New("mock: address must be host:port")
	}
	return d, nil
}

func (d *dialer) Dial(ctx context.Context) (net.Conn, error) {
	return d.d.DialContext(ctx, "tcp", d.Address)
}

func (d *dialer) Close() error { return nil }

type listener struct {
	Address string `json:"listen"`
	ln      net.Listener
}

func newListener(raw json.RawMessage) (crossloom.Listener, error) {
	l := &listener{}
	if err := crossloom.DecodeSettings(raw, l); err != nil {
		return nil, err
	}
	if _, _, err := net.SplitHostPort(l.Address); err != nil {
		return nil, errors.New("mock: listen must be host:port")
	}
	return l, nil
}

func (l *listener) Listen() error {
	if l.ln != nil {
		return errors.New("mock: already listening")
	}
	ln, err := net.Listen("tcp", l.Address)
	if err != nil {
		return err
	}
	l.ln = ln
	return nil
}

func (l *listener) Accept() (net.Conn, error) {
	if l.ln == nil {
		return nil, errors.New("mock: not listening")
	}
	return l.ln.Accept()
}

func (l *listener) Close() error {
	if l.ln == nil {
		return nil
	}
	return l.ln.Close()
}
