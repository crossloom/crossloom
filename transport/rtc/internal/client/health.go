package client

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/crossloom/crossloom/transport/rtc/internal/mux"

	"github.com/crossloom/crossloom/transport/rtc/internal/control"
	"github.com/crossloom/crossloom/transport/rtc/internal/logger"
	"github.com/crossloom/crossloom/transport/rtc/internal/transport"
	"github.com/crossloom/crossloom/transport/rtc/internal/tunnelcore"
)

func (c *Client) startControlLoop(
	ctx context.Context,
	cfg Config,
	cancel context.CancelFunc,
	stream *mux.Stream,
) {
	controlCtx, stop := context.WithCancel(ctx)
	// the peer is told we are leaving on this stream, once, whoever gets there
	// first
	var notified sync.Once
	notify := func() {
		notified.Do(func() { tunnelcore.NotifyControlClose(stream) })
	}
	c.sessMu.Lock()
	c.controlStop = stop
	c.controlNotify = notify
	c.sessMu.Unlock()
	pingInterval := cfg.Liveness.Interval
	if pingInterval <= 0 {
		pingInterval = control.DefaultInterval
	}
	runner := tunnelcore.ControlRunner{
		Transport: c.ln, Config: cfg.Liveness,
		BeforeClose: notify,
		LogFields: func() string {
			c.sessMu.RLock()
			defer c.sessMu.RUnlock()
			return "role=client session=" + c.sessionID
		},
		OnPong: func(control.Health) {
			c.controlLastPong.Store(time.Now())
			c.notifyLinkHealth(false)
		},
		// a peer that closes the control stream on purpose says this session is
		// over, not that this room is
		OnDeath: func(err error) {
			reason := reconnectLiveness
			if errors.Is(err, control.ErrClosedByPeer) {
				reason = reconnectPeerClose
			}
			c.onSessionDeath(ctx, cfg, cancel, stream, reason)
		},
		// payload on our streams, not every frame that opens
		Progress: func() uint64 {
			c.sessMu.RLock()
			defer c.sessMu.RUnlock()
			return c.conn.PayloadBytes()
		},
		// the data conn, not the control one: the control plane is a separate
		// KCP session and stays healthy while the data plane is wedged
		SendStalled: func() bool {
			c.sessMu.RLock()
			defer c.sessMu.RUnlock()
			return c.conn.SendStalled()
		},
	}
	c.goTracked(func() { c.watchControlStaleness(controlCtx, pingInterval) })
	c.goTracked(func() { runner.Run(controlCtx, stream) })
}

func (c *Client) watchControlStaleness(ctx context.Context, interval time.Duration) {
	const staleFactor = 2
	threshold := staleFactor * interval
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			last, ok := c.controlLastPong.Load().(time.Time)
			c.notifyLinkHealth(ok && time.Since(last) > threshold)
		}
	}
}

func (c *Client) notifyLinkHealth(unhealthy bool) {
	if observer, ok := c.ln.(transport.LinkHealthObserver); ok {
		observer.NotifyLinkHealth(unhealthy)
	}
}

func (c *Client) shutdown() {
	c.sessMu.RLock()
	notify := c.controlNotify
	c.sessMu.RUnlock()
	// before anything is closed, and synchronously: a notice still in flight
	// when the transport goes is a notice the server never reads
	if notify != nil {
		notify()
	}
	c.sessMu.Lock()
	pair := c.pair
	controlStop := c.controlStop
	session := c.session
	controlSession := c.controlSess
	conn := c.conn
	controlConn := c.controlConn
	c.pair = nil
	controlStream := c.controlStrm
	c.controlStrm, c.controlStop = nil, nil
	c.controlNotify = nil
	c.session, c.controlSess = nil, nil
	c.conn, c.controlConn = nil, nil
	c.sessMu.Unlock()
	if controlStop != nil {
		controlStop()
	}
	closeClientPair(pair, session, controlSession)
	if pair == nil {
		if conn != nil {
			_ = conn.Close()
		}
		if controlConn != nil {
			_ = controlConn.Close()
		}
	}
	if c.ln != nil {
		_ = c.ln.Close()
	}
	if controlStream != nil {
		_ = controlStream.Close()
	}
	c.waitGoroutines()
}

func (c *Client) waitGoroutines() {
	grace := c.shutdownGrace
	if grace <= 0 {
		grace = defaultShutdownGrace
	}
	done := make(chan struct{})
	go func() {
		c.wg.Wait()
		close(done)
	}()
	timer := time.NewTimer(grace)
	defer timer.Stop()
	select {
	case <-done:
	case <-timer.C:
		logger.Warnf("client shutdown: goroutines still running after %s", grace)
	}
}

func (c *Client) onData(data []byte) {
	c.sessMu.RLock()
	conn := c.conn
	c.sessMu.RUnlock()
	tunnelcore.PushData(conn, data)
}
