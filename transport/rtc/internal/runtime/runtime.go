// package runtime holds infrastructure shared by the server and client
package runtime

import (
	"encoding/hex"
	"errors"
	"fmt"
	"time"

	"github.com/crossloom/crossloom/transport/rtc/internal/mux"

	"github.com/crossloom/crossloom/transport/rtc/internal/control"
	"github.com/crossloom/crossloom/transport/rtc/internal/crypto"
	"github.com/crossloom/crossloom/transport/rtc/internal/transport"
)

const (
	// the fixed smux frame header size
	SmuxFrameOverhead = 8
	// the non-payload overhead added around each smux frame before it reaches
	// the transport payload limit
	SmuxWireOverhead = crypto.WireOverhead + SmuxFrameOverhead
	// the smallest useful encrypted transport payload cap that can still carry
	// a non-empty smux frame
	MinSmuxWirePayload = SmuxWireOverhead + 1

	smuxMaxFrameSize     = 32 * 1024
	smuxMaxReceiveBuffer = 32 * 1024 * 1024
	smuxMaxStreamBuffer  = 4 * 1024 * 1024
)

var ErrKeyRequired = errors.New("key is required")

var ErrKeySize = errors.New("key must be 32 bytes")

// decodes a 64-char hex PSK and creates role-aware v2 keys
func SetupKeySet(keyHex string, role crypto.Role) (*crypto.KeySet, error) {
	if keyHex == "" {
		return nil, ErrKeyRequired
	}
	key, err := hex.DecodeString(keyHex)
	if err != nil {
		return nil, fmt.Errorf("failed to decode key: %w", err)
	}
	if len(key) != 32 {
		return nil, fmt.Errorf("%w, got %d", ErrKeySize, len(key))
	}
	keys, err := crypto.NewKeySet(key, role)
	if err != nil {
		return nil, fmt.Errorf("failed to create key set: %w", err)
	}
	return keys, nil
}

// returns the tuned smux config used on both ends
func SmuxConfig(maxWirePayload int) *mux.Config {
	cfg := &mux.Config{}
	cfg.KeepAliveDisabled = false
	cfg.MaxFrameSize = smuxMaxFrameSize
	clampMaxFrameSize(cfg, maxWirePayload)
	cfg.MaxReceiveBuffer, cfg.MaxStreamBuffer = smuxMaxReceiveBuffer, smuxMaxStreamBuffer
	cfg.KeepAliveInterval = 10 * time.Second
	cfg.KeepAliveTimeout = 30 * time.Second
	return cfg
}

// SmuxConfig with a relaxed keep-alive timeout for transports whose provider
// can legitimately go silent for tens of seconds (vp8channel/goolom
// publisher-PC reconnect + SFU renegotiation)
func SmuxConfigLong(maxWirePayload int) *mux.Config {
	cfg := SmuxConfig(maxWirePayload)
	cfg.KeepAliveTimeout = 120 * time.Second
	return cfg
}

// reports whether the transport routes control-plane traffic on an isolated
// channel (transport.ControlPlane)
func IsControlPlane(tr transport.Transport) bool {
	_, ok := tr.(transport.ControlPlane)
	return ok
}

// returns the data-plane smux config appropriate for the transport
func SmuxConfigFor(tr transport.Transport) *mux.Config {
	maxWirePayload := MaxPayload(tr)
	if IsControlPlane(tr) {
		return SmuxConfigLong(maxWirePayload)
	}
	return SmuxConfig(maxWirePayload)
}

// returns the control-stream pong timeout for a transport
func LivenessTimeout(tr transport.Transport) time.Duration {
	if IsControlPlane(tr) {
		return 45 * time.Second
	}
	return control.DefaultTimeout
}

// returns a lean smux config for the isolated control-plane session
func ControlSmuxConfig(maxWirePayload int) *mux.Config {
	cfg := &mux.Config{}
	cfg.MaxFrameSize = smuxMaxFrameSize
	clampMaxFrameSize(cfg, maxWirePayload)
	// tiny buffers: control frames are at most a few hundred bytes
	cfg.MaxReceiveBuffer = 256 * 1024
	cfg.MaxStreamBuffer = 32 * 1024
	// disable smux keepalive - control.Run runs its own ping/pong loop
	cfg.KeepAliveDisabled = true
	return cfg
}

func clampMaxFrameSize(cfg *mux.Config, maxWirePayload int) {
	if maxWirePayload >= MinSmuxWirePayload {
		maxFrameSize := maxWirePayload - SmuxWireOverhead
		if maxFrameSize < cfg.MaxFrameSize {
			cfg.MaxFrameSize = maxFrameSize
		}
	}
}

func MaxPayload(tr transport.Transport) int {
	return tr.Features().MaxPayloadSize
}
