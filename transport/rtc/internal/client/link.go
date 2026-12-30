package client

import (
	"context"
	"crypto/ed25519"
	"errors"
	"fmt"
	"time"

	"github.com/crossloom/crossloom/transport/rtc/internal/mux"

	"github.com/crossloom/crossloom/transport/rtc/internal/handshake"
	"github.com/crossloom/crossloom/transport/rtc/internal/logger"
	"github.com/crossloom/crossloom/transport/rtc/internal/roomhint"
	"github.com/crossloom/crossloom/transport/rtc/internal/transport"
	"github.com/crossloom/crossloom/transport/rtc/internal/tunnelcore"
)

const peerWaitTimeout = handshake.DefaultTimeout

// how long the client waits for SERVER_WELCOME before it sends CLIENT_HELLO
// again on a fresh stream, keeping the earlier streams open
var helloResendInterval = 2 * time.Second

// bounds the streams one handshake may open
const maxHelloAttempts = 8

func (c *Client) bringUpLink(ctx context.Context, cfg Config, cancel context.CancelFunc) error {
	c.reconnectMu.Lock()
	defer c.reconnectMu.Unlock()
	linkCfg := tunnelcore.BuildTransportConfig(cfg.LinkConfig, c.linkRole())
	link, err := transport.New(ctx, cfg.Transport, linkCfg)
	if err != nil {
		return fmt.Errorf("failed to create link: %w", err)
	}
	c.ln = link
	link.SetEndedCallback(func(reason string) {
		logger.Infof("Client link reported conference end: %s", reason)
		cancel()
	})
	link.SetShouldReconnect(func() bool { return ctx.Err() == nil })
	link.SetReconnectCallback(func() {
		if ctx.Err() == nil {
			c.onProviderReconnect(ctx, cfg, cancel)
		}
	})
	if connectErr := link.Connect(ctx); connectErr != nil {
		return fmt.Errorf("failed to connect link: %w", connectErr)
	}
	c.goTracked(func() { link.WatchConnection(ctx) })
	conn, controlConn := c.newConns()
	c.sessMu.Lock()
	c.conn, c.controlConn = conn, controlConn
	c.sessMu.Unlock()
	pair, err := tunnelcore.NewSessionPairWithConns(
		link, conn, controlConn, tunnelcore.ClientRole,
	)
	if err != nil {
		if pair != nil {
			_ = pair.Close()
		}
		return fmt.Errorf("create smux sessions: %w", err)
	}
	opened := openSession(ctx, pair.ControlSession, c.deviceID, handshake.DefaultTimeout, c.serverKey)
	if opened.err != nil {
		err = c.classifyHandshakeFailure(opened.err, conn, controlConn)
		_ = pair.Close()
		return fmt.Errorf("handshake: %w", err)
	}
	if err := c.adopt(conn, controlConn, opened.share); err != nil {
		_ = pair.Close()
		return err
	}
	control, sessionID := opened.stream, opened.sessionID
	if err := confirmPeer(link, opened.peerID); err != nil {
		_ = pair.Close()
		return err
	}
	if waitErr := waitForPeer(ctx, link); waitErr != nil {
		_ = pair.Close()
		return waitErr
	}
	logger.Infof("session %s opened (device=%s)", sessionID, c.deviceID)
	c.sessMu.Lock()
	c.installPairLocked(pair)
	c.controlStrm = control
	c.sessionID = sessionID
	c.sessMu.Unlock()
	conn.Mark()
	controlConn.Mark()
	c.signalSessionReady()
	c.startControlLoop(ctx, cfg, cancel, control)
	return nil
}

func waitForPeer(ctx context.Context, link transport.Transport) error {
	waiter, ok := link.(transport.PeerReadyTransport)
	if !ok {
		return nil
	}
	waitCtx, cancel := context.WithTimeout(ctx, peerWaitTimeout)
	defer cancel()
	if err := waiter.WaitForPeer(waitCtx); err != nil {
		return fmt.Errorf("wait for peer: %w", err)
	}
	return nil
}

func confirmPeer(link transport.Transport, peerID string) error {
	if peerID == "" {
		return nil
	}
	identity, ok := link.(transport.PeerIdentity)
	if !ok {
		return fmt.Errorf("confirm peer: %w", transport.ErrPeerIdentityUnsupported)
	}
	if err := identity.ConfirmPeer(peerID); err != nil {
		return fmt.Errorf("confirm peer: %w", err)
	}
	return nil
}

// sends the hellos and returns the stream the first welcome came back on.
// timeout bounds two waits in turn
func openSession(
	ctx context.Context,
	session *mux.Session,
	deviceID string,
	timeout time.Duration,
	serverKey ed25519.PublicKey,
) helloResult {
	race := &helloRace{
		session: session, deviceID: deviceID, serverKey: serverKey,
		replies: make(chan helloResult, maxHelloAttempts),
	}
	first, err := race.openFirst(ctx, timeout)
	if err != nil {
		return helloResult{err: err}
	}
	race.deadline = time.Now().Add(timeout)
	race.start(first)
	resend := time.NewTicker(helloResendInterval)
	defer resend.Stop()
	for {
		select {
		case <-ctx.Done():
			race.closeAllBut(nil)
			return helloResult{err: fmt.Errorf("handshake client: %w", ctx.Err())}
		case <-resend.C:
			if !race.resend() && race.pending == 0 {
				return race.fail()
			}
		case r := <-race.replies:
			if result, done := race.settle(ctx, r); done {
				return result
			}
		}
	}
}

type helloResult struct {
	stream    *mux.Stream
	sessionID string
	peerID    string
	share     *handshake.Share
	err       error
}

// one handshake's hellos in flight: each on its own stream with its own
// challenge, all sharing one deadline
type helloRace struct {
	session  *mux.Session
	deviceID string
	deadline time.Time
	// pins the server
	serverKey ed25519.PublicKey
	reason    error // what the race ends with if nobody wins it
	replies   chan helloResult
	streams   []*mux.Stream
	pending   int
}

// opens the first hello's stream, waiting at most timeout for this side's path
// to take its SYN, and less if ctx ends
func (h *helloRace) openFirst(ctx context.Context, timeout time.Duration) (*mux.Stream, error) {
	opened := make(chan helloResult, 1)
	go func() {
		stream, err := h.session.OpenStream()
		opened <- helloResult{stream: stream, err: err}
	}()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case r := <-opened:
		if r.err != nil {
			return nil, fmt.Errorf("open control stream: %w", r.err)
		}
		return r.stream, nil
	case <-ctx.Done():
		return nil, fmt.Errorf("handshake client: %w", ctx.Err())
	case <-timer.C:
		return nil, fmt.Errorf("open control stream: %w", mux.ErrTimeout)
	}
}

func (h *helloRace) send() error {
	stream, err := h.session.OpenStream()
	if err != nil {
		return fmt.Errorf("open control stream: %w", err)
	}
	h.start(stream)
	return nil
}

// sends a hello on an open stream and reads its reply off the loop
func (h *helloRace) start(stream *mux.Stream) {
	h.streams = append(h.streams, stream)
	h.pending++
	_ = stream.SetDeadline(h.deadline)
	go func() {
		answer, err := handshake.Dial(stream, handshake.Offer{
			DeviceID: h.deviceID, ServerKey: h.serverKey,
		})
		h.replies <- helloResult{
			stream: stream, sessionID: answer.SessionID, peerID: answer.PeerID, share: answer.Share, err: err,
		}
	}()
}

// reports whether the cap, the deadline and the session allow another hello
func (h *helloRace) mayResend() bool {
	return len(h.streams) < maxHelloAttempts && time.Until(h.deadline) > helloResendInterval/2 && !h.session.IsClosed()
}

func (h *helloRace) resend() bool {
	if !h.mayResend() {
		return false
	}
	if err := h.send(); err != nil {
		logger.Debugf("handshake: resend hello: %v", err)
		return false
	}
	return true
}

func (h *helloRace) closeAllBut(keep *mux.Stream) {
	for _, stream := range h.streams {
		if stream != keep {
			_ = stream.Close()
		}
	}
}

// takes one stream's result and reports whether the race is decided
func (h *helloRace) settle(ctx context.Context, r helloResult) (helloResult, bool) {
	h.pending--
	if r.err == nil {
		_ = r.stream.SetDeadline(time.Time{})
		h.closeAllBut(r.stream)
		return r, true
	}
	_ = r.stream.Close()
	h.note(r.err)
	if ctx.Err() != nil {
		h.closeAllBut(nil)
		return helloResult{err: fmt.Errorf("handshake client: %w", ctx.Err())}, true
	}
	if h.serverKey != nil {
		if h.pending > 0 || h.mayResend() {
			return helloResult{}, false
		}
		return h.fail(), true
	}
	if !helloAnswered(r.err) && (h.pending > 0 || h.resend()) {
		return helloResult{}, false
	}
	return h.fail(), true
}

// keeps what says most about a race nobody wins
func (h *helloRace) note(err error) {
	switch {
	case errors.Is(h.reason, handshake.ErrServerUnproven):
	case h.serverKey != nil && helloRefused(h.reason) && !errors.Is(err, handshake.ErrServerUnproven):
	default:
		h.reason = err
	}
}

func (h *helloRace) fail() helloResult {
	h.closeAllBut(nil)
	return helloResult{err: fmt.Errorf("handshake client: %w", h.reason)}
}

// reports whether the peer replied to a hello, however badly
func helloAnswered(err error) bool {
	return errors.Is(err, handshake.ErrRejected) ||
		errors.Is(err, handshake.ErrProtocolVersion) ||
		errors.Is(err, handshake.ErrUnexpectedMessage) ||
		errors.Is(err, handshake.ErrChallengeMismatch) ||
		errors.Is(err, handshake.ErrFrameTooLarge)
}

// re-establishes the session over the connection the provider has just rebuilt,
// on a goroutine of its own
func (c *Client) onProviderReconnect(ctx context.Context, cfg Config, cancel context.CancelFunc) {
	run, gen := c.recovery.take(ctx)
	c.goTracked(func() {
		defer c.recovery.release(gen)
		c.handleReconnect(ctx, run, cfg, cancel, reconnectProvider)
	})
}

// re-handshakes over the connection the provider has just rebuilt, tearing down
// whatever session it finds
func (c *Client) handleReconnect(ctx, run context.Context, cfg Config, cancel context.CancelFunc, reason string) {
	expect := c.recovery.generation()
	c.reconnectMu.Lock()
	defer c.reconnectMu.Unlock()
	if run.Err() != nil {
		return
	}
	c.dropSessionLocked(reason, nil)
	if result := c.retryHandshake(ctx, run, cfg, cancel, reason); result != roundOpened && run.Err() == nil {
		c.afterFailedRound(ctx, cfg, cancel, result, expect)
	}
}

// gives up the session whose control stream the liveness loop declared dead and
// hands the rebuild to the provider, whose callback then drives the handshake
func (c *Client) onSessionDeath(
	ctx context.Context, cfg Config, cancel context.CancelFunc, dead *mux.Stream, reason string,
) {
	expect := c.recovery.generation()
	c.reconnectMu.Lock()
	defer c.reconnectMu.Unlock()
	if !c.dropSessionLocked(reason, dead) || c.ln == nil {
		return
	}
	c.rebuildProvider(ctx, cfg, cancel, reason, expect, false)
}

// tears the installed session down, or with dead set only the session whose
// control stream that is
func (c *Client) dropSessionLocked(reason string, dead *mux.Stream) bool {
	if dead != nil {
		c.sessMu.RLock()
		current := c.controlStrm == dead
		c.sessMu.RUnlock()
		if !current {
			return false
		}
	}
	logger.Infof("client reconnect reason=%s - tearing down smux session", reason)
	tunnelcore.ResetPeer(c.ln)
	c.sessMu.RLock()
	if c.pair != nil {
		_ = c.pair.CloseConns()
	} else {
		if c.conn != nil {
			_ = c.conn.Close()
		}
		if c.controlConn != nil {
			_ = c.controlConn.Close()
		}
	}
	c.sessMu.RUnlock()
	c.sessMu.Lock()
	oldPair := c.pair
	oldControl := c.controlStrm
	oldControlStop := c.controlStop
	oldSession := c.session
	oldControlSession := c.controlSess
	c.pair = nil
	// clear the conns rather than installing replacements
	c.conn, c.controlConn = nil, nil
	c.session, c.controlSess = nil, nil
	c.controlStrm, c.controlStop = nil, nil
	c.sessionID = ""
	c.sessMu.Unlock()
	if oldControlStop != nil {
		oldControlStop()
	}
	closeClientPair(oldPair, oldSession, oldControlSession)
	if oldControl != nil {
		_ = oldControl.Close()
	}
	return true
}

func closeClientPair(pair *tunnelcore.SessionPair, session, controlSession *mux.Session) {
	if pair != nil {
		_ = pair.Close()
		return
	}
	if session != nil {
		_ = session.Close()
	}
	if controlSession != nil && controlSession != session {
		_ = controlSession.Close()
	}
}

// asks the provider for a new connection, whose callback then drives the
// handshake
func (c *Client) rebuildProvider(
	ctx context.Context, cfg Config, cancel context.CancelFunc, reason string, expect uint64, owned bool,
) {
	if !c.armFallback(ctx, cfg, cancel, expect, owned, false) {
		return
	}
	if c.ln != nil {
		c.ln.Reconnect(reason)
	}
}

// waits before anything else is tried, and has the wait end in a new connection
// unless the peer refused this client
func (c *Client) afterFailedRound(
	ctx context.Context, cfg Config, cancel context.CancelFunc, result roundResult, expect uint64,
) {
	if !c.armFallback(ctx, cfg, cancel, expect, true, result != roundRefused) {
		return
	}
	c.failedRounds.Add(1)
}

// how long the fallback waits before the next round
func (c *Client) recoveryPause() time.Duration {
	pause := c.livenessFallback
	if pause <= 0 {
		pause = defaultLivenessFallback
	}
	if n := c.failedRounds.Load(); n > 0 {
		pause <<= uint(min(n, maxRecoveryBackoff))
	}
	return min(pause, maxRecoveryPause)
}

// what happens next when there is no session
func (c *Client) armFallback(
	ctx context.Context, cfg Config, cancel context.CancelFunc, expect uint64, owned, ask bool,
) bool {
	run, gen, ok := c.recovery.takeIf(ctx, expect, owned)
	if !ok {
		return false
	}
	delay := c.recoveryPause()
	c.goTracked(func() {
		defer c.recovery.release(gen)
		timer := time.NewTimer(delay)
		defer timer.Stop()
		select {
		case <-run.Done():
			return
		case <-timer.C:
		}
		if c.sessionEstablished() {
			return
		}
		if ask {
			logger.Warnf("client reconnect: no session after %s - asking the provider for a new connection", delay)
			c.rebuildProvider(ctx, cfg, cancel, reconnectHandshake, gen, true)
			return
		}
		logger.Warnf("client reconnect: no session after %s - handshaking again", delay)
		c.reconnectMu.Lock()
		defer c.reconnectMu.Unlock()
		if run.Err() != nil || c.sessionEstablished() {
			return
		}
		if result := c.retryHandshake(ctx, run, cfg, cancel, reconnectFallback); result != roundOpened &&
			run.Err() == nil {
			c.afterFailedRound(ctx, cfg, cancel, result, gen)
		}
	})
	return true
}

func (c *Client) sessionEstablished() bool {
	c.sessMu.RLock()
	defer c.sessMu.RUnlock()
	return c.session != nil && !c.session.IsClosed() && c.sessionID != ""
}

type roundResult uint8

const (
	// a later recovery took over, or the client is going down
	roundStopped roundResult = iota
	// a session is up
	roundOpened
	// nobody answered, so the connection itself may be the problem
	roundSilent
	// the peer answered and refused; another connection to it would be refused
	// the same way
	roundRefused
	// the handshake failed and nothing in the room had sent a frame while it
	// ran, so there is nobody here to handshake with
	roundEmpty
)

func (c *Client) retryHandshake(
	ctx, run context.Context, cfg Config, cancel context.CancelFunc, reason string,
) roundResult {
	const (
		initialDelay = 300 * time.Millisecond
		maxDelay     = 5 * time.Second
	)
	delay := initialDelay
	if c.retryDelay > 0 {
		delay = c.retryDelay
	}
	maxAttempts := maxHandshakeAttempts(reason)
	for attempt := 1; ; attempt++ {
		if run.Err() != nil {
			return roundStopped
		}
		logger.Infof("client reconnect attempt=%d reason=%s", attempt, reason)
		switch result := c.tryReopenSession(ctx, run, cfg, cancel, attempt); result {
		case roundOpened, roundStopped:
			return result
		case roundRefused:
			logger.Warnf("client reconnect: the peer refused the handshake (reason=%s) - "+
				"waiting before another try", reason)
			return result
		case roundEmpty:
			logger.Warnf("client reconnect: nobody in the room answered or sent a frame (reason=%s)", reason)
			return result
		case roundSilent:
		}
		if maxAttempts > 0 && attempt >= maxAttempts {
			logger.Warnf("client reconnect: exhausted %d handshake attempts (reason=%s) - "+
				"pausing before the next try", attempt, reason)
			return roundSilent
		}
		select {
		case <-run.Done():
			return roundStopped
		case <-time.After(delay):
		}
		if delay < maxDelay {
			delay *= 2
			if delay > maxDelay {
				delay = maxDelay
			}
		}
	}
}

func maxHandshakeAttempts(reason string) int {
	switch reason {
	case reconnectProvider:
		return 5
	case reconnectFallback:
		return 3
	default:
		return 0
	}
}

// runs one handshake and reports how it ended
func (c *Client) tryReopenSession(
	ctx, run context.Context,
	cfg Config,
	cancel context.CancelFunc,
	attempt int,
) roundResult {
	conn, controlConn := c.newConns()
	c.leavePrevious(conn, controlConn)
	c.sessMu.Lock()
	oldConn, oldControlConn := c.conn, c.controlConn
	c.conn, c.controlConn = conn, controlConn
	c.sessMu.Unlock()
	if oldConn != nil {
		_ = oldConn.Close()
	}
	if oldControlConn != nil {
		_ = oldControlConn.Close()
	}
	pair, err := tunnelcore.NewSessionPairWithConns(
		c.ln, conn, controlConn, tunnelcore.ClientRole,
	)
	if err != nil {
		logger.Warnf("smux re-init failed (attempt %d): %v", attempt, err)
		if pair != nil {
			_ = pair.Close()
		}
		return roundSilent
	}
	opened := openSession(
		run, pair.ControlSession, c.deviceID, c.helloTimeout(), c.serverKey,
	)
	if err := opened.err; err != nil {
		classified := c.classifyHandshakeFailure(err, conn, controlConn)
		c.lastErr.Store(&classified)
		if run.Err() == nil {
			logger.Warnf("handshake on reconnect failed (attempt %d): %v", attempt, classified)
		}
		_ = pair.Close()
		return handshakeOutcome(run, c.serverKey != nil, err, classified)
	}
	if err := c.adopt(conn, controlConn, opened.share); err != nil {
		logger.Warnf("handshake on reconnect failed (attempt %d): %v", attempt, err)
		_ = pair.Close()
		return roundSilent
	}
	control, sessionID := opened.stream, opened.sessionID
	if err := confirmPeer(c.ln, opened.peerID); err != nil {
		logger.Warnf("peer confirmation on reconnect failed (attempt %d): %v", attempt, err)
		_ = pair.Close()
		return roundSilent
	}
	if waitErr := waitForPeer(run, c.ln); waitErr != nil {
		logger.Warnf("wait for peer on reconnect failed (attempt %d): %v", attempt, waitErr)
		_ = pair.Close()
		return roundSilent
	}
	// a recovery that took over while this handshake ran is rebuilding the
	// connection it ran on; it installs its own session
	if run.Err() != nil {
		_ = pair.Close()
		return roundStopped
	}
	logger.Infof("session %s reopened (device=%s)", sessionID, c.deviceID)
	c.sessMu.Lock()
	c.installPairLocked(pair)
	c.controlStrm = control
	c.sessionID = sessionID
	c.sessMu.Unlock()
	conn.Mark()
	controlConn.Mark()
	c.signalSessionReady()
	c.failedRounds.Store(0)
	c.startControlLoop(ctx, cfg, cancel, control)
	return roundOpened
}

func handshakeOutcome(run context.Context, pinned bool, err, classified error) roundResult {
	switch {
	case run.Err() != nil:
		return roundStopped
	case helloRefused(err) && !pinned:
		return roundRefused
	case errors.Is(classified, ErrNoPeer):
		return roundEmpty
	default:
		return roundSilent
	}
}

// reports whether the peer decided about this client
func helloRefused(err error) bool {
	return errors.Is(err, handshake.ErrRejected) || errors.Is(err, handshake.ErrProtocolVersion)
}

func (c *Client) helloTimeout() time.Duration {
	if c.handshakeTimeout > 0 {
		return c.handshakeTimeout
	}
	return handshake.DefaultTimeout
}

func (c *Client) installPairLocked(pair *tunnelcore.SessionPair) {
	c.pair = pair
	c.conn = pair.DataConn
	c.controlConn = pair.ControlConn
	c.session = pair.DataSession
	c.controlSess = pair.ControlSession
}

func (c *Client) signalSessionReady() {
	c.sessMu.Lock()
	old := c.sessionReady
	c.sessionReady = make(chan struct{})
	c.sessMu.Unlock()
	close(old)
}

// returns the live session together with the ready channel that will fire when
// it is replaced, both read in one critical section
func (c *Client) sessionSnapshot() (*mux.Session, string, <-chan struct{}) {
	c.sessMu.RLock()
	defer c.sessMu.RUnlock()
	return c.session, c.sessionID, c.sessionReady
}

func (c *Client) linkRole() tunnelcore.LinkRoleConfig {
	return tunnelcore.LinkRoleConfig{
		DeviceID: c.deviceID, OnData: c.onData, OnDatagram: c.onDatagram,
		RequireTargetedPeer: true,
		DefaultICE:          roomhint.ICETCP,
	}
}
