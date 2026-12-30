package engine

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/crossloom/crossloom/transport/rtc/internal/logger"
	"github.com/crossloom/crossloom/transport/rtc/internal/protect"
)

const (
	reconnectFailureWindow = 5 * time.Minute
	reconnectBackoffStep   = 2 * time.Second
	reconnectBackoffMax    = 30 * time.Second

	// and noRouteProbeMax pace the probe socket while the host refuses sockets
	// (awaitRoute)
	noRouteProbeInitial = time.Second
	noRouteProbeMax     = 8 * time.Second
	noRouteMaxWait      = 5 * time.Minute
)

type ReconnectRequest uint8

const (
	// means the session state or policy rejected the request
	ReconnectRejected ReconnectRequest = iota
	// means the request claimed the reconnect queue slot
	ReconnectQueued
	// means another request already owns the queue slot
	ReconnectCoalesced
)

type ReconnectorConfig struct {
	MaxAttempts   int
	CountFailures bool
	Reconnect     func(context.Context) error
	IsNonFailure  func(error) bool
	OnError       func(error)
	OnLimit       func(string)
	LimitReason   string
	// the wait after the n-th failed attempt; nil keeps the reconnector's own
	Backoff func(n int) time.Duration
	// says whether a socket can be opened right now; nil means
	// protect.ProbeRoute, which asks the host protector
	RouteProbe func() bool
}

// serializes and coalesces reconnect requests for an engine
type Reconnector struct {
	maxAttempts   int
	countFailures bool
	reconnect     func(context.Context) error
	isNonFailure  func(error) bool
	onError       func(error)
	onLimit       func(string)
	limitReason   string
	backoff       func(int) time.Duration

	routeProbe          func() bool
	noRouteProbeInitial time.Duration
	noRouteProbeMax     time.Duration
	noRouteMaxWait      time.Duration

	queueOnce sync.Once
	queue     chan struct{}
	// counts every request that reached the queue
	queued atomic.Uint64

	onReconnect     atomic.Pointer[func()]
	shouldReconnect atomic.Pointer[func() bool]
	onEnded         atomic.Pointer[func(string)]

	counterMu   sync.Mutex
	count       int
	windowStart time.Time
	lastRequest time.Time
	now         func() time.Time
}

func (r *Reconnector) Configure(cfg ReconnectorConfig) {
	r.maxAttempts = cfg.MaxAttempts
	r.countFailures = cfg.CountFailures
	r.reconnect = cfg.Reconnect
	r.isNonFailure = cfg.IsNonFailure
	r.onError = cfg.OnError
	r.onLimit = cfg.OnLimit
	r.limitReason = cfg.LimitReason
	r.backoff = cfg.Backoff
	r.now = time.Now
	r.routeProbe = cfg.RouteProbe
	if r.routeProbe == nil {
		r.routeProbe = protect.ProbeRoute
	}
	r.noRouteProbeInitial = noRouteProbeInitial
	r.noRouteProbeMax = noRouteProbeMax
	r.noRouteMaxWait = noRouteMaxWait
	r.queueOnce.Do(func() { r.queue = make(chan struct{}, 1) })
}

func (r *Reconnector) SetReconnectCallback(cb func()) {
	if cb == nil {
		r.onReconnect.Store(nil)
		return
	}
	r.onReconnect.Store(&cb)
}

func (r *Reconnector) SetShouldReconnect(fn func() bool) {
	if fn == nil {
		r.shouldReconnect.Store(nil)
		return
	}
	r.shouldReconnect.Store(&fn)
}

func (r *Reconnector) SetEndedCallback(cb func(string)) {
	if cb == nil {
		r.onEnded.Store(nil)
		return
	}
	r.onEnded.Store(&cb)
}

// reports whether the current reconnect policy allows a retry
func (r *Reconnector) ShouldReconnect() bool {
	fn := r.shouldReconnect.Load()
	return fn == nil || (*fn)()
}

// queues a reconnect unless session state or policy rejects it
func (r *Reconnector) Request(closed, reconnecting bool) ReconnectRequest {
	if closed || reconnecting || !r.ShouldReconnect() {
		return ReconnectRejected
	}
	select {
	case r.reconnectQueue() <- struct{}{}:
		r.queued.Add(1)
		return ReconnectQueued
	default:
		return ReconnectCoalesced
	}
}

// says whether a request waits in the queue, without adding one
func (r *Reconnector) ReconnectPending() bool { return len(r.reconnectQueue()) > 0 }

// services reconnect requests until the context or done signal ends
func (r *Reconnector) Watch(ctx context.Context, done <-chan struct{}) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-done:
			return
		case <-r.reconnectQueue():
			if r.handleAttempt(ctx, done) {
				return
			}
		}
	}
}

func (r *Reconnector) handleAttempt(ctx context.Context, done <-chan struct{}) bool {
	if r.countFailures {
		return r.handleFailureAttempts(ctx, done)
	}
	return r.handleRequestAttempt(ctx, done)
}

func (r *Reconnector) handleRequestAttempt(ctx context.Context, done <-chan struct{}) bool {
	// the bound is re-checked every iteration, not once before the loop
	for {
		if r.awaitRoute(ctx, done) {
			return true
		}
		count := r.nextRequestCount()
		if count > r.maxAttempts {
			r.reconnectLimitReached()
			return true
		}
		seen := r.queued.Load()
		err := r.reconnect(ctx)
		if err == nil {
			r.dropRequestsOlderThan(seen)
			return false
		}
		r.reportError(err)
		if waitReconnect(ctx, done, r.backoffFor(count, reconnectBackoff(count))) {
			return true
		}
	}
}

func (r *Reconnector) handleFailureAttempts(ctx context.Context, done <-chan struct{}) bool {
	for {
		if r.awaitRoute(ctx, done) {
			return true
		}
		failures := r.failureCount()
		if failures > r.maxAttempts {
			r.reconnectLimitReached()
			return true
		}
		backoff := reconnectBackoff(failures)
		seen := r.queued.Load()
		err := r.reconnect(ctx)
		if err == nil || r.isExpectedNonFailure(err) {
			r.resetFailures()
			r.dropRequestsOlderThan(seen)
			return false
		}
		r.reportError(err)
		r.recordFailure()
		if waitReconnect(ctx, done, r.backoffFor(failures+1, backoff)) {
			return true
		}
	}
}

// holds the next attempt while the host protector refuses sockets
func (r *Reconnector) awaitRoute(ctx context.Context, done <-chan struct{}) bool {
	probe := r.routeProbe
	if probe == nil || probe() {
		return false
	}
	started := r.currentTime()
	delay := r.noRouteProbeInitial
	logger.Infof("reconnect: no route out, the host refuses sockets; probing again in %s, for up to %s",
		delay, r.noRouteMaxWait)
	for {
		if waitReconnect(ctx, done, delay) {
			return true
		}
		if probe() {
			logger.Infof("reconnect: route is back after %s", r.currentTime().Sub(started).Round(time.Second))
			return false
		}
		if r.currentTime().Sub(started) >= r.noRouteMaxWait {
			logger.Warnf("reconnect: still no route after %s; attempting anyway", r.noRouteMaxWait)
			return false
		}
		if delay < r.noRouteProbeMax {
			delay = min(delay*2, r.noRouteProbeMax)
		}
	}
}

func (r *Reconnector) nextRequestCount() int {
	r.counterMu.Lock()
	defer r.counterMu.Unlock()
	now := r.currentTime()
	if r.lastRequest.IsZero() || now.Sub(r.lastRequest) > reconnectFailureWindow {
		r.count = 0
	}
	r.count++
	r.lastRequest = now
	return r.count
}

func (r *Reconnector) failureCount() int {
	r.counterMu.Lock()
	defer r.counterMu.Unlock()
	if !r.windowStart.IsZero() && r.currentTime().Sub(r.windowStart) > reconnectFailureWindow {
		r.count = 0
		r.windowStart = time.Time{}
	}
	return r.count
}

func (r *Reconnector) recordFailure() {
	r.counterMu.Lock()
	defer r.counterMu.Unlock()
	r.count++
	if r.windowStart.IsZero() {
		r.windowStart = r.currentTime()
	}
}

func (r *Reconnector) resetFailures() {
	r.counterMu.Lock()
	r.count = 0
	r.windowStart = time.Time{}
	r.counterMu.Unlock()
}

func (r *Reconnector) currentTime() time.Time {
	if r.now != nil {
		return r.now()
	}
	return time.Now()
}

func (r *Reconnector) isExpectedNonFailure(err error) bool {
	return r.isNonFailure != nil && r.isNonFailure(err)
}

func (r *Reconnector) reportError(err error) {
	if r.onError != nil {
		r.onError(err)
	}
}

func (r *Reconnector) reconnectLimitReached() {
	if r.onLimit != nil {
		r.onLimit(r.limitReason)
		return
	}
	r.SignalEnded(r.limitReason)
}

func (r *Reconnector) reconnectQueue() chan struct{} {
	r.queueOnce.Do(func() { r.queue = make(chan struct{}, 1) })
	return r.queue
}

// drain removes coalesced requests after a successful reconnect
func (r *Reconnector) dropRequestsOlderThan(seen uint64) {
	if r.queued.Load() != seen {
		return
	}
	r.Drain()
}

func (r *Reconnector) Drain() bool {
	drained := false
	for {
		select {
		case <-r.reconnectQueue():
			drained = true
		default:
			return drained
		}
	}
}

func (r *Reconnector) NotifyReconnect() {
	if cb := r.onReconnect.Load(); cb != nil {
		(*cb)()
	}
}

func (r *Reconnector) SignalEnded(reason string) {
	if cb := r.onEnded.Load(); cb != nil {
		(*cb)(reason)
	}
}

// the wait after the n-th failure: the configured one, else own
func (r *Reconnector) backoffFor(n int, own time.Duration) time.Duration {
	if r.backoff != nil {
		return r.backoff(n)
	}
	return own
}

func reconnectBackoff(count int) time.Duration {
	backoff := time.Duration(count) * reconnectBackoffStep
	if backoff > reconnectBackoffMax {
		return reconnectBackoffMax
	}
	return backoff
}

func waitReconnect(ctx context.Context, done <-chan struct{}, delay time.Duration) bool {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return true
	case <-done:
		return true
	case <-timer.C:
		return false
	}
}
