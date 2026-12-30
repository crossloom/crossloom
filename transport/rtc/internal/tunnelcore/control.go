package tunnelcore

import (
	"context"
	"fmt"
	"io"

	"github.com/crossloom/crossloom/transport/rtc/internal/mux"

	"github.com/crossloom/crossloom/transport/rtc/internal/control"
	"github.com/crossloom/crossloom/transport/rtc/internal/logger"
	"github.com/crossloom/crossloom/transport/rtc/internal/runtime"
	"github.com/crossloom/crossloom/transport/rtc/internal/transport"
)

func SendControlClose(stream *mux.Stream) error {
	if err := control.SendClose(stream); err != nil {
		return fmt.Errorf("send control close: %w", err)
	}
	return nil
}

// runs one control stream with shared tuning and health tracking
type ControlRunner struct {
	Transport transport.Transport
	Config    control.Config
	LogFields func() string
	OnPong    func(control.Health)
	OnDeath   func(error)
	// reports payload received from the peer; see control.Config
	Progress func() uint64
	// reports that the data plane stopped sending; see control.Config
	SendStalled func() bool
	// tells the peer this side is leaving, while the stream is still open; see
	// control.Config.BeforeClose
	BeforeClose func()
}

// blocks until the control stream stops, then invokes OnDeath unless ctx was
// canceled
func (r ControlRunner) Run(ctx context.Context, stream io.ReadWriteCloser) {
	cfg := r.tunedConfig()
	cfg.BeforeClose = r.BeforeClose
	err := control.Run(ctx, stream, cfg)
	if ctx.Err() != nil {
		return
	}
	if err != nil {
		logger.Warnf("control stream ended %s: %v", r.fields(), err)
	}
	if r.OnDeath != nil {
		r.OnDeath(err)
	}
}

func (r ControlRunner) tunedConfig() control.Config {
	cfg := r.Config
	if cfg.Timeout == 0 {
		cfg.Timeout = runtime.LivenessTimeout(r.Transport)
	}
	onPong := cfg.OnPong
	onMissed := cfg.OnMissedPong
	onUnhealthy := cfg.OnUnhealthy
	cfg.OnPong = func(health control.Health) {
		if r.OnPong != nil {
			r.OnPong(health)
		}
		logger.Debugf("control alive %s rtt=%v seq=%d", r.fields(), health.RTT, health.Seq)
		if onPong != nil {
			onPong(health)
		}
	}
	cfg.OnMissedPong = func(missed int) {
		logger.Warnf("control missed pong %s missed=%d", r.fields(), missed)
		if onMissed != nil {
			onMissed(missed)
		}
	}
	cfg.Progress = r.Progress
	cfg.OnStalled = func(timedOut int) {
		logger.Warnf("control pong late %s but the peer is still sending — not counting %d as missed", r.fields(), timedOut)
	}
	cfg.SendStalled = r.SendStalled
	cfg.OnSendStalled = func() {
		logger.Warnf("control healthy %s but the data plane has stopped sending — tearing the session down", r.fields())
	}
	cfg.OnUnhealthy = func(missed int) {
		logger.Warnf("control unhealthy %s missed=%d", r.fields(), missed)
		if onUnhealthy != nil {
			onUnhealthy(missed)
		}
	}
	return cfg
}

func (r ControlRunner) fields() string {
	if r.LogFields == nil {
		return ""
	}
	return r.LogFields()
}
