package jitsi

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pion/webrtc/v4"

	"github.com/crossloom/crossloom/transport/rtc/internal/engine"
	"github.com/crossloom/crossloom/transport/rtc/internal/logger"
)

// how long a relay pair may take to bring SCTP up
const relaySCTPDeadline = 5 * time.Second

// the line (after "jitsi: ") a session writes when ICE connected over a relay
// pair
const RelayPairLog = engine.RelayPairLog

const directPairLog = engine.DirectPairLog

// chooses the one TURN host an attempt offers. skipped is never pruned
type turnRotation struct {
	mu      sync.Mutex
	skipped map[string]bool
	current []string
}

// the host of a turn: or turns: URL, lowercased; "" for any other URL
func turnURLHost(u string) string {
	host, _ := engine.TURNURLHostPort(u)
	return host
}

// keeps every non-TURN URL and the TURN URLs of one host: the first, in the
// order offered, that is not skipped
func (r *turnRotation) offer(in []webrtc.ICEServer) ([]webrtc.ICEServer, string) {
	var hosts []string
	for _, srv := range in {
		for _, u := range srv.URLs {
			if h := turnURLHost(u); h != "" && !slices.Contains(hosts, h) {
				hosts = append(hosts, h)
			}
		}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.current = hosts
	if len(hosts) == 0 {
		return in, ""
	}
	chosen := ""
	for _, h := range hosts {
		if !r.skipped[h] {
			chosen = h
			break
		}
	}
	if chosen == "" {
		clear(r.skipped)
		chosen = hosts[0]
	}
	return filterTURN(in, func(u string) bool { return turnURLHost(u) == chosen }), chosen
}

// keeps every non-TURN URL and the TURN URLs keep accepts, and drops the
// servers left with no URL
func filterTURN(in []webrtc.ICEServer, keep func(url string) bool) []webrtc.ICEServer {
	out := make([]webrtc.ICEServer, 0, len(in))
	for _, srv := range in {
		urls := make([]string, 0, len(srv.URLs))
		for _, u := range srv.URLs {
			if turnURLHost(u) == "" || keep(u) {
				urls = append(urls, u)
			}
		}
		if len(urls) == 0 {
			continue
		}
		srv.URLs = urls
		out = append(out, srv)
	}
	return out
}

// skips host, the one an attempt was offered
func (r *turnRotation) fail(host string) (int, int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if host == "" {
		return 0, 0
	}
	if r.skipped == nil {
		r.skipped = map[string]bool{}
	}
	r.skipped[host] = true
	left := 0
	for _, h := range r.current {
		if r.skipped[h] {
			left++
		}
	}
	return left, len(r.current)
}

// applies the session's ICE policy to the library's configuration
func (s *Session) iceConfig(c webrtc.Configuration) (webrtc.Configuration, string) {
	host := ""
	if s.signalSession() {
		c.ICEServers, host = s.turns.offer(c.ICEServers)
	}
	return c, host
}

var errRelayNoSCTP = errors.New("the relay pair carried no SCTP")

var errAttemptSuperseded = errors.New("the attempt was superseded")

// one peer connection's try: made in negotiatePC before the handlers are wired,
// it holds the TURN host it was offered ("" for none), its context (cancel
// takes a cause) and whether its ICE ever connected
type attempt struct {
	host      string
	ctx       context.Context
	cancel    context.CancelCauseFunc
	connected atomic.Bool
	blamed    atomic.Bool
	pairLog   atomic.Bool
}

func (s *Session) newAttempt() *attempt {
	parent := s.runCtx
	if parent == nil {
		parent = context.Background()
	}
	ctx, cancel := context.WithCancelCause(parent)
	return &attempt{ctx: ctx, cancel: cancel}
}

// ctx that also ends with the attempt, carrying its cause; the returned stop
// releases it
func (a *attempt) join(ctx context.Context) (context.Context, func()) {
	if a == nil {
		return ctx, func() {}
	}
	joined, cancel := context.WithCancelCause(ctx)
	stop := context.AfterFunc(a.ctx, func() { cancel(context.Cause(a.ctx)) })
	return joined, func() {
		stop()
		cancel(nil)
	}
}

// skips the attempt's host, once for the attempt, and reports whether it did
// and how many hosts are left out of how many
func (s *Session) blame(a *attempt) (int, int, bool) {
	if a == nil || a.host == "" || !a.blamed.CompareAndSwap(false, true) {
		return 0, 0, false
	}
	skipped, of := s.turns.fail(a.host)
	return skipped, of, true
}

func nextHostText(skipped, of int) string {
	switch {
	case of <= 1:
		return "the only TURN host is tried again"
	case skipped >= of:
		return "every TURN host failed, starting over"
	}
	return "another TURN host next attempt (" + strconv.Itoa(skipped) + " of " + strconv.Itoa(of) + " left out)"
}

type relayProbe interface {
	// the type of the selected pair's local candidate; false while no pair is
	// selected
	localCandidateType() (webrtc.ICECandidateType, bool)
	sctpConnected() bool
}

type pcProbe struct{ pc *webrtc.PeerConnection }

func (p pcProbe) localCandidateType() (webrtc.ICECandidateType, bool) {
	return selectedLocalType(p.pc)
}

func (p pcProbe) sctpConnected() bool {
	if p.pc == nil {
		return false
	}
	sctp := p.pc.SCTP()
	return sctp != nil && sctp.State() == webrtc.SCTPTransportStateConnected
}

// the local candidate type of pc's selected pair
func selectedLocalType(pc *webrtc.PeerConnection) (webrtc.ICECandidateType, bool) {
	if pc == nil || pc.SCTP() == nil || pc.SCTP().Transport() == nil {
		return 0, false
	}
	ice := pc.SCTP().Transport().ICETransport()
	if ice == nil {
		return 0, false
	}
	pair, err := ice.GetSelectedCandidatePair()
	if err != nil || pair == nil || pair.Local == nil {
		return 0, false
	}
	return pair.Local.Typ, true
}

// the ICE state handler of the attempt's peer connection
func (s *Session) onICEState(att *attempt, pc *webrtc.PeerConnection, state webrtc.ICEConnectionState) {
	logger.Debugf("jitsi ICE state: %s", state)
	if state != webrtc.ICEConnectionStateConnected {
		return
	}
	att.connected.Store(true)
	s.onICEConnected(att, pcProbe{pc})
}

// logs the kind of pair the attempt's ICE connected over, once per attempt,
// candidate types only, never an address
func (s *Session) onICEConnected(att *attempt, p relayProbe) {
	typ, ok := p.localCandidateType()
	if !ok || !att.pairLog.CompareAndSwap(false, true) {
		return
	}
	if typ != webrtc.ICECandidateTypeRelay {
		logger.Infof("jitsi: %s", directPairLog)
		return
	}
	logger.Infof("jitsi: %s", RelayPairLog)
	if s.signalSession() && s.sctpPending.Load() {
		s.goLaunch(func() { s.watchRelayPair(att, p) })
	}
}

// leaves the attempt's TURN host out of the next attempts and ends the attempt
// when its relay pair has carried no SCTP by the deadline
func (s *Session) watchRelayPair(att *attempt, p relayProbe) {
	d := s.relayDeadline
	if d <= 0 {
		d = relaySCTPDeadline
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-att.ctx.Done():
		return
	case <-timer.C:
	}
	if att.ctx.Err() != nil || s.closed.Load() || p.sctpConnected() {
		return
	}
	if skipped, of, ok := s.blame(att); ok {
		logger.Warnf("jitsi: the relay pair carried no SCTP for %s - %s", d, nextHostText(skipped, of))
	}
	att.cancel(errRelayNoSCTP)
}

// leaves the attempt's TURN host out when its ICE failed without ever
// connecting
func (s *Session) noteFailedICE(att *attempt) {
	if att == nil || att.connected.Load() {
		return
	}
	if skipped, of, ok := s.blame(att); ok {
		logger.Warnf("jitsi: ICE never connected - %s", nextHostText(skipped, of))
	}
}

// the error of a bridge wait that ended for att
func (s *Session) bridgeEnded(att *attempt, err error) error {
	if att != nil && s.cur.Load() != att {
		return fmt.Errorf("%w: %w", errAttemptSuperseded, err)
	}
	return err
}
