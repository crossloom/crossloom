package jitsi

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"time"

	"github.com/crossloom/crossloom/transport/rtc/internal/j"

	"github.com/crossloom/crossloom/transport/rtc/internal/logger"
)

const (
	// stays below JVB's practical 16 KiB websocket limit
	bridgeMaxMessageSize = 16 * 1024
	bridgeOpenTimeout    = 30 * time.Second
	// sendLoop must not wait through a full reconnect because it is the only
	// consumer of both bounded queues
	jSessionWaitTimeout = 2 * time.Second

	// the JVB bridge-channel message class used for opaque raw payloads
	colibriClassEndpointMessage = "EndpointMessage"

	// bounds what may pile up below sendLoop on its way out
	bridgeBacklogHighWater = 256 * 1024
	bridgeBacklogPoll      = 5 * time.Millisecond
)

var bridgeMagic = [4]byte{'O', 'L', 'R', '1'}

func (s *Session) openBridgeWS(ctx context.Context, jSess *j.Session) error {
	return s.openBridge(ctx, jSess, "", "colibri-ws", jSess.OpenBridge)
}

func (s *Session) openBridgeSCTP(ctx context.Context, jSess *j.Session) error {
	wait := s.waitSCTP
	if wait == nil {
		wait = func(ctx context.Context, sess *j.Session) error { return sess.WaitBridgeSCTP(ctx) }
	}
	return s.openBridge(ctx, jSess, " sctp", "sctp", func(ctx context.Context) error { return wait(ctx, jSess) })
}

// the context's cause when err is that context ending (j returns ctx.Err(),
// which says "canceled" and not why), else err
func whyEnded(ctx context.Context, err error) error {
	if ctxErr := ctx.Err(); ctxErr != nil && errors.Is(err, ctxErr) {
		return fmt.Errorf("%w", context.Cause(ctx))
	}
	return err
}

// opens the SCTP bridge of att's peer connection on a context that also ends
// with the attempt
func (s *Session) openAttemptBridge(ctx context.Context, jSess *j.Session, att *attempt) error {
	bctx, stop := att.join(ctx)
	err := s.openBridgeSCTP(bctx, jSess)
	stop()
	if err != nil {
		return s.bridgeEnded(att, err)
	}
	s.sctpPending.Store(false)
	return nil
}

func (s *Session) openBridge(
	ctx context.Context,
	jSess *j.Session,
	errorSuffix string,
	transport string,
	open func(context.Context) error,
) error {
	bctx, bcancel := context.WithTimeout(ctx, bridgeOpenTimeout)
	err := open(bctx)
	bcancel()
	if err != nil {
		return fmt.Errorf("open bridge%s: %w", errorSuffix, whyEnded(bctx, err))
	}
	s.peerEndpoint.Store(nil)
	s.markBridgeReady()
	s.requestPeerVideo(ctx, jSess)
	logger.Infof("jitsi: bridge open %s (endpoints=%v)", transport, endpointList(jSess))
	return nil
}

// the room's other occupants, for the log, and nothing at all for a session
// with no connection behind it
func endpointList(jSess *j.Session) []string {
	if jSess == nil || jSess.Conn == nil {
		return nil
	}
	return jSess.Endpoints()
}

// the height the receiver constraints ask for
const videoMaxHeight = 720

// establishes the receiver constraints on the bridge that was just opened
func (s *Session) requestPeerVideo(ctx context.Context, jSess *j.Session) {
	if !s.shouldRequestVideo() {
		return
	}
	ask := s.askVideo
	if ask == nil {
		ask = func(ctx context.Context, sess *j.Session) error {
			return sess.RequestVideo(ctx, videoMaxHeight)
		}
	}
	if err := ask(ctx, jSess); err != nil {
		logger.Debugf("jitsi: request video: %v", s.withhold(err))
	}
}

// how long the latched endpoint is trusted as a destination after the last
// frame from it
const peerLatchFresh = 30 * time.Second

// where a frame that belongs to no peer queue goes
func (s *Session) broadcastTarget() string {
	ep := s.peerEndpoint.Load()
	if ep == nil {
		return ""
	}
	if seen := s.peerEndpointSeen.Load(); seen == 0 ||
		time.Since(time.Unix(0, seen)) > peerLatchFresh {
		return ""
	}
	return *ep
}

// queues a broadcast bridge frame, waiting for room in the queue
func (s *Session) Send(data []byte) error {
	if s.closed.Load() {
		return ErrSessionClosed
	}
	if !s.bridgeReady.Load() {
		return ErrBridgeNotReady
	}
	framed, err := s.encodeBridgeFrame(data, "")
	if err != nil {
		return err
	}
	return s.enqueueBridgeFrame(framed)
}

// queues a bridge frame for a specific Jitsi endpoint
func (s *Session) SendTo(peerID string, data []byte) error {
	if peerID == "" {
		return s.Send(data)
	}
	if s.closed.Load() {
		return ErrSessionClosed
	}
	if !s.bridgeReady.Load() {
		return ErrBridgeNotReady
	}
	framed, err := s.encodeBridgeFrame(data, peerID)
	if err != nil {
		return err
	}
	return s.enqueuePeerBridgeFrame(peerID, framed)
}

func (s *Session) enqueueBridgeFrame(framed []byte) error {
	if len(framed) > bridgeMaxMessageSize {
		return ErrSendTooLarge
	}
	select {
	case s.sendQueue <- framed:
		return nil
	case <-s.done:
		return ErrSessionClosed
	}
}

// queues a frame on the peer's own queue and wakes the sender
func (s *Session) enqueuePeerBridgeFrame(peerID string, framed []byte) error {
	if len(framed) > bridgeMaxMessageSize {
		return ErrSendTooLarge
	}
	pq := s.peerQueueFor(peerID)
	defer s.releasePeerQueue(pq)
	select {
	case pq.ch <- framed:
		s.wakePeerSender()
		return nil
	case <-s.done:
		return ErrSessionClosed
	}
}

// returns the peer's queue with a reference held; the caller releases it once
// its frame is in (or the session is gone)
func (s *Session) peerQueueFor(peerID string) *peerQueue {
	s.peerQueueMu.Lock()
	defer s.peerQueueMu.Unlock()
	pq := s.peerQueues[peerID]
	if pq == nil {
		pq = &peerQueue{ch: make(chan []byte, defaultSendQueueSize)}
		s.peerQueues[peerID] = pq
	}
	pq.refs++
	pq.lastUsed = time.Now()
	return pq
}

func (s *Session) releasePeerQueue(pq *peerQueue) {
	s.peerQueueMu.Lock()
	pq.refs--
	s.peerQueueMu.Unlock()
}

func (s *Session) wakePeerSender() {
	select {
	case s.peerWake <- struct{}{}:
	default:
	}
}

func (s *Session) sendLoop() {
	var retry <-chan time.Time
	for {
		select {
		case <-s.done:
			return
		case data, ok := <-s.sendQueue:
			if !ok {
				return
			}
			s.sendBridgeFrame(s.broadcastTarget(), data)
		case <-s.peerWake:
			retry = s.drainPeerQueuesRetry()
		case <-retry:
			retry = s.drainPeerQueuesRetry()
		}
	}
}

// drains the peer queues and, when the relay window held some back, says when
// to look again
func (s *Session) drainPeerQueuesRetry() <-chan time.Time {
	if !s.drainPeerQueues() {
		return nil
	}
	return time.After(s.relayWins.Timing().Retry)
}

// sends one frame per peer per pass, round-robin, until every peer queue is
// empty or held by its relay window, serving the broadcast queue between peers
// so a busy room does not starve it
func (s *Session) drainPeerQueues() bool {
	for {
		s.peerQueueMu.Lock()
		peers := make([]string, 0, len(s.peerQueues))
		queues := make([]*peerQueue, 0, len(s.peerQueues))
		for id, pq := range s.peerQueues {
			peers = append(peers, id)
			queues = append(queues, pq)
		}
		s.peerQueueMu.Unlock()

		progressed, held := false, false
		for i, pq := range queues {
			select {
			case <-s.done:
				return false
			default:
			}
			if len(pq.ch) > 0 && !s.relayReady(peers[i]) {
				held = true
			} else {
				select {
				case data := <-pq.ch:
					s.sendBridgeFrame(peers[i], data)
					progressed = true
				default:
				}
			}
			select {
			case data := <-s.sendQueue:
				s.sendBridgeFrame(s.broadcastTarget(), data)
			default:
			}
		}
		if !progressed {
			s.reapPeerQueues()
			return held
		}
	}
}

func (s *Session) reapPeerQueues() {
	cutoff := time.Now().Add(-peerQueueIdle)
	s.peerQueueMu.Lock()
	defer s.peerQueueMu.Unlock()
	for id, pq := range s.peerQueues {
		if pq.refs == 0 && len(pq.ch) == 0 && pq.lastUsed.Before(cutoff) {
			delete(s.peerQueues, id)
			s.relayWins.Reset(id)
			s.dropSeqLane(id)
		}
	}
}

func (s *Session) sendBridgeFrame(to string, data []byte) {
	if !s.outboundFrameCurrent(data) {
		return
	}
	send := s.bridgeSender()
	if send == nil {
		return
	}
	if !s.waitBridgeRoom() || (s.onPeerData == nil && !s.waitRelayRoom(to, data)) || !s.outboundFrameCurrent(data) {
		return
	}
	s.stampSeq(to, data)
	if err := send(to, data); err != nil {
		if s.closed.Load() {
			return
		}
		logger.Debugf("jitsi bridge send: %v", s.withhold(err))
		return
	}
	s.relaySent(to, len(data))
}

// returns what puts a frame on the bridge
func (s *Session) bridgeSender() func(to string, frame []byte) error {
	if s.sendHook != nil {
		return s.sendHook
	}
	jSess := s.waitJSession()
	if jSess == nil {
		return nil
	}
	return func(to string, frame []byte) error { return sendEndpointRaw(jSess, to, frame) }
}

func (s *Session) bridgeBacklog() int {
	backlog := 0
	s.pcMu.Lock()
	pc := s.pc
	s.pcMu.Unlock()
	if pc != nil {
		if sctp := pc.SCTP(); sctp != nil {
			backlog += sctp.BufferedAmount()
		}
	}
	if jSess := s.jSess.Load(); jSess != nil {
		backlog += jSess.BridgeSendQueueDepth() * bridgeMaxMessageSize
	}
	return backlog
}

// holds the sender until the backlog below it is under the high-water mark
func (s *Session) waitBridgeRoom() bool {
	gauge := s.backlogGauge
	if gauge == nil {
		gauge = s.bridgeBacklog
	}
	var held time.Time
	peak := 0
	for {
		backlog := gauge()
		if backlog <= bridgeBacklogHighWater {
			if !held.IsZero() && time.Since(held) >= time.Second {
				logger.Debugf("jitsi bridge: sender held %v behind a %d-byte backlog",
					time.Since(held).Round(time.Millisecond), peak)
			}
			return true
		}
		if held.IsZero() {
			held = time.Now()
		}
		peak = max(peak, backlog)
		select {
		case <-s.done:
			return false
		case <-time.After(bridgeBacklogPoll):
		}
	}
}

// mirrors the wire shape of a Jitsi Videobridge EndpointMessage
type endpointMessage struct {
	ColibriClass string             `json:"colibriClass"`
	To           string             `json:"to"`
	MsgPayload   endpointRawPayload `json:"msgPayload"`
}

type endpointRawPayload struct {
	Raw string `json:"raw"`
}

// sends opaque bytes as msgPayload.raw instead of the nonstandard top-level
// "raw" field used by the underlying j library's BridgeSendRaw
func sendEndpointRaw(jSess *j.Session, to string, data []byte) error {
	br := jSess.Bridge()
	if br == nil {
		return ErrBridgeNotReady
	}
	if err := br.SendJSON(newEndpointMessage(to, data)); err != nil {
		return fmt.Errorf("send endpoint message: %w", err)
	}
	return nil
}

// sendEndpointRaw that never waits: a websocket bridge with a full queue drops
// the message instead
func trySendEndpointRaw(jSess *j.Session, to string, data []byte) error {
	br := jSess.Bridge()
	if br == nil {
		return ErrBridgeNotReady
	}
	if err := br.TrySendJSON(newEndpointMessage(to, data)); err != nil {
		return fmt.Errorf("try send endpoint message: %w", err)
	}
	return nil
}

// wraps data as the JVB relays it to endpoint to
func newEndpointMessage(to string, data []byte) endpointMessage {
	return endpointMessage{
		ColibriClass: colibriClassEndpointMessage,
		To:           to,
		MsgPayload: endpointRawPayload{
			Raw: base64.StdEncoding.EncodeToString(data),
		},
	}
}

// installs a session and republishes the readiness signal used by sendLoop
func (s *Session) setJSession(sess *j.Session) *j.Session {
	old := s.jSess.Swap(sess)

	s.jSessMu.Lock()
	defer s.jSessMu.Unlock()
	if s.jSessReady == nil {
		s.jSessReady = make(chan struct{})
	}
	if sess == nil {
		select {
		case <-s.jSessReady:
			s.jSessReady = make(chan struct{})
		default:
		}
		return old
	}
	select {
	case <-s.jSessReady:
	default:
		close(s.jSessReady)
	}
	return old
}

func (s *Session) waitJSession() *j.Session {
	if s.closed.Load() {
		return nil
	}
	if jSess := s.jSess.Load(); jSess != nil {
		return jSess
	}

	s.jSessMu.Lock()
	if s.jSessReady == nil {
		s.jSessReady = make(chan struct{})
	}
	ready := s.jSessReady
	s.jSessMu.Unlock()

	timer := time.NewTimer(jSessionWaitTimeout)
	defer timer.Stop()
	select {
	case <-ready:
		return s.jSess.Load()
	case <-s.done:
		return nil
	case <-timer.C:
		return nil
	}
}

func (s *Session) recvLoop() {
	s.recvMu.Lock()
	defer s.recvMu.Unlock()

	gen := s.bridgeGen.Load()
	jSess := s.jSess.Load()
	if jSess == nil || (s.onData == nil && s.onPeerData == nil) || !s.bridgeReady.Load() {
		logger.Debugf("jitsi: recvLoop early exit jSess=%v onData=%v onPeerData=%v bridgeReady=%v",
			jSess != nil, s.onData != nil, s.onPeerData != nil, s.bridgeReady.Load())
		return
	}
	msgs := jSess.BridgeMessages()
	if msgs == nil {
		logger.Debugf("jitsi: recvLoop: BridgeMessages() returned nil, exiting")
		return
	}
	logger.Debugf("jitsi: recvLoop started")
	for {
		select {
		case <-s.done:
			return
		case msg, ok := <-msgs:
			if !s.deliverBridgeMessageGen(gen, msg, ok) {
				return
			}
		}
	}
}

func (s *Session) deliverBridgeMessageGen(gen uint64, msg j.BridgeMessage, ok bool) bool {
	if !ok {
		if !s.closed.Load() {
			s.requestReconnectGen(gen, "jitsi bridge closed")
		}
		return false
	}
	raw := decodeRaw(msg)
	if s.handleWindowFrame(msg.From, raw) {
		return true
	}
	payload, valid := bridgePayload(raw, s.dataMagic())
	if !valid {
		return true
	}
	sf, deliverable := s.readSeqFrame(msg.From, payload)
	if !deliverable {
		return true
	}
	if s.onPeerData != nil && msg.From != "" {
		return s.deliverPeerBridgePayload(msg.From, payload, sf)
	}
	data, accepted := s.acceptEpochFrame(payload)
	if !accepted {
		return true
	}
	if s.sequenced && !s.admitSeq(msg.From, sf) {
		return true
	}
	if !s.requireTargetedPeer || s.peerEpoch.Load() != 0 {
		s.latchPeerEndpoint(msg.From)
	}
	if len(data) == 0 {
		return true
	}
	s.onData(data)
	return true
}

// returns a decoded payload that carries the session's data magic (OLR1, or
// OLR2 for a sequenced session)
func bridgePayload(payload []byte, magic [4]byte) ([]byte, bool) {
	if payload == nil {
		return nil, false
	}
	if len(payload) < len(magic) || !bytes.Equal(payload[:len(magic)], magic[:]) {
		return nil, false
	}
	return payload, true
}

func (s *Session) deliverPeerBridgePayload(from string, payload []byte, sf seqFrame) bool {
	data, ok := s.acceptPeerEpochFrame(from, payload)
	if !ok || (s.sequenced && !s.admitSeq(from, sf)) || len(data) == 0 {
		return true
	}
	s.onPeerData(from, data)
	return true
}

func decodeRaw(m j.BridgeMessage) []byte {
	if m.Class != colibriClassEndpointMessage {
		return nil
	}
	enc, ok := rawFieldFrom(m.Fields)
	if !ok {
		return nil
	}
	out, err := base64.StdEncoding.DecodeString(enc)
	if err != nil {
		return nil
	}
	return out
}

func rawFieldFrom(fields map[string]any) (string, bool) {
	if payload, ok := fields["msgPayload"].(map[string]any); ok {
		if raw, ok := payload["raw"].(string); ok {
			return raw, true
		}
	}
	raw, ok := fields["raw"].(string)
	return raw, ok
}

func (s *Session) markBridgeReady() {
	s.bridgeGen.Add(1)
	s.bridgeReady.Store(true)
}
