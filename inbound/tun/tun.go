// Package tun is an inbound that terminates IP packets from a TUN device
// in a userspace TCP/IP stack (gVisor netstack).
//
// The module only reads and writes packets. Creating addresses, bringing
// the device up and installing routes is the job of whoever runs crossloom.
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
	// Name of a device to create or attach to (Linux only).
	Name string `json:"name"`
	// FD of an already opened device, for example from Android VpnService
	// or a parent process.
	FD *int `json:"fd"`
	// MTU of the device.
	MTU uint32 `json:"mtu"`
	// UDPTimeout closes a UDP flow after this long without packets from
	// the device. 0 keeps flows open until the inbound is closed.
	UDPTimeout *crossloom.Duration `json:"udp_timeout"`
}

type inbound struct {
	s settings

	mu     sync.Mutex
	eng    *engine
	closed bool
}

// New validates settings. The device is opened by Start.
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

// device carries one IP packet per call, without any framing.
type device interface {
	ReadPacket(buf []byte) (int, error)
	WritePacket(pkt []byte) error
	Close() error
}
