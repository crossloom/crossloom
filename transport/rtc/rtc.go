// package rtc carries streams through the room of a video call
package rtc

import (
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"sync"

	"github.com/crossloom/crossloom/pkg/crossloom"

	"github.com/crossloom/crossloom/transport/rtc/internal/room"
	"github.com/crossloom/crossloom/transport/rtc/internal/tunnelcore"
)

func init() {
	crossloom.RegisterTransport("rtc", crossloom.TransportFactories{Dialer: newDialer, Listener: newListener})
}

func newDialer(raw json.RawMessage) (crossloom.Dialer, error) {
	var s room.DialerSettings
	if err := crossloom.DecodeSettings(raw, &s); err != nil {
		return nil, fmt.Errorf("rtc: %w", err)
	}
	d, err := s.New(0)
	if err != nil {
		return nil, fmt.Errorf("rtc: %w", err)
	}
	return d, nil
}

type listener struct {
	*room.Listener
	accept chan net.Conn
	done   chan struct{}
	once   sync.Once
}

func newListener(raw json.RawMessage) (crossloom.Listener, error) {
	var s room.ListenerSettings
	if err := crossloom.DecodeSettings(raw, &s); err != nil {
		return nil, fmt.Errorf("rtc: %w", err)
	}
	l, err := s.New(0)
	if err != nil {
		return nil, fmt.Errorf("rtc: %w", err)
	}
	return &listener{Listener: l, accept: make(chan net.Conn), done: make(chan struct{})}, nil
}

func (l *listener) Listen() error {
	return l.Start(func(_ string, s *tunnelcore.Stream) {
		select {
		case l.accept <- s:
		case <-l.done:
			s.Close()
		}
	}, nil)
}

func (l *listener) Accept() (net.Conn, error) {
	select {
	case c := <-l.accept:
		return c, nil
	case <-l.done:
		return nil, net.ErrClosed
	}
}

func (l *listener) Close() error {
	err := errors.New("closed twice")
	l.once.Do(func() {
		close(l.done)
		err = l.Listener.Close()
	})
	return err
}
