// tun inbound: ip packets from a tun device end in a userspace stack (gvisor
// netstack). addresses and routes are set up outside
package tun

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"sync"
	"time"

	"github.com/crossloom/crossloom/pkg/crossloom"
)

func init() {
	crossloom.RegisterInbound("tun", New)
}

type settings struct {
	// device to create or attach to, linux only
	Name string `json:"name"`
	// an already opened device, e.g. from android VpnService or a parent
	// process
	FD  *int   `json:"fd"`
	MTU uint32 `json:"mtu"`
	// idle time after which a udp flow closes; 0 keeps it until the
	// inbound closes
	UDPTimeout *crossloom.Duration `json:"udp_timeout"`
}

type inbound struct {
	s settings

	mu     sync.Mutex
	eng    *engine
	closed bool
}

// only validates; Start opens the device
func New(raw json.RawMessage) (crossloom.Inbound, error) {
	var s settings
	if err := crossloom.DecodeSettings(raw, &s); err != nil {
		return nil, fmt.Errorf("tun: %w", err)
	}
	switch {
	case (s.Name == "") == (s.FD == nil):
		return nil, errors.New("tun: exactly one of name and fd is required")
	case s.FD != nil && *s.FD < 0:
		return nil, errors.New("tun: fd must not be negative")
	case s.MTU == 0:
		return nil, errors.New("tun: mtu is required")
	case s.UDPTimeout == nil:
		return nil, errors.New("tun: udp_timeout is required")
	}
	if s.Name != "" && !canCreate {
		return nil, errors.New("tun: name is not supported on this system, use fd")
	}
	return &inbound{s: s}, nil
}

func (t *inbound) Start(ctx context.Context, h crossloom.Handler) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		return net.ErrClosed
	}
	if t.eng != nil {
		return errors.New("tun: already started")
	}
	var dev device
	var err error
	if t.s.FD != nil {
		dev, err = openFD(*t.s.FD)
	} else {
		dev, err = create(t.s.Name)
	}
	if err != nil {
		return fmt.Errorf("tun: %w", err)
	}
	t.eng, err = start(ctx, dev, h, t.s.MTU, time.Duration(*t.s.UDPTimeout))
	if err != nil {
		dev.Close()
		return fmt.Errorf("tun: %w", err)
	}
	return nil
}

func (t *inbound) Close() error {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.closed = true
	if t.eng == nil {
		return nil
	}
	err := t.eng.close()
	t.eng = nil
	return err
}

// one ip packet per call, no framing
type device interface {
	ReadPacket(buf []byte) (int, error)
	WritePacket(pkt []byte) error
	Close() error
}
