// package control implements the post-handshake control stream protocol
package control

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/crossloom/crossloom/transport/rtc/internal/framing"
)

const (
	// identifies the control stream wire format
	ProtoVersion = 1
	// caps one control frame
	MaxMessageSize = 16 * 1024
	// the default interval between ping probes
	DefaultInterval = 10 * time.Second
	// the default time to wait for a pong
	DefaultTimeout = 15 * time.Second
	// the default number of consecutive missed pongs before the stream is
	// marked unhealthy
	DefaultFailures = 4
	// bounds how many probes in a row payload progress may excuse
	maxStalledProbes = 3
)

type MsgType string

const (
	// sent periodically to prove control-stream liveness
	TypePing MsgType = "CONTROL_PING"
	// replies to a ping with the same sequence and timestamp
	TypePong MsgType = "CONTROL_PONG"
	// tells the peer this control session is intentionally closing
	TypeClose MsgType = "CONTROL_CLOSE"
)

var (
	ErrUnhealthy         = errors.New("control stream unhealthy")
	ErrClosedByPeer      = errors.New("control stream closed by peer")
	ErrProtocolVersion   = errors.New("incompatible control protocol version")
	ErrUnexpectedMessage = errors.New("unexpected control message")
)

type Message struct {
	Version      int     `json:"version"`
	Type         MsgType `json:"type"`
	Seq          uint64  `json:"seq,omitempty"`
	SentUnixNano int64   `json:"sent_unix_nano,omitempty"`
}

type Health struct {
	Seq      uint64
	RTT      time.Duration
	LastSeen time.Time
}

type Config struct {
	Interval time.Duration
	Timeout  time.Duration
	Failures int

	// called after a matching pong is received
	OnPong func(Health)
	// called when one or more outstanding pongs time out
	OnMissedPong func(missed int)
	// called before Run returns ErrUnhealthy
	OnUnhealthy func(missed int)
	// reports a monotonic count of payload received from the peer
	Progress func() uint64
	// called when payload progress excuses timed-out probes
	OnStalled func(timedOut int)
	// reports whether the data plane has given up putting bytes on the wire
	SendStalled func() bool
	// called before Run returns because the data plane stopped sending
	OnSendStalled func()
	// called once, on cancellation, while the stream can still carry a frame
	BeforeClose func()
}

func (cfg Config) withDefaults() Config {
	if cfg.Interval <= 0 {
		cfg.Interval = DefaultInterval
	}
	if cfg.Timeout <= 0 {
		cfg.Timeout = DefaultTimeout
	}
	if cfg.Failures <= 0 {
		cfg.Failures = DefaultFailures
	}
	return cfg
}

// drives bidirectional ping/pong liveness until ctx is canceled, rw closes, or
// the configured failure threshold is reached
func Run(ctx context.Context, rw io.ReadWriteCloser, cfg Config) error {
	cfg = cfg.withDefaults()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	state := &state{
		rw:      rw,
		cfg:     cfg,
		pending: make(map[uint64]time.Time),
		now:     time.Now,
		out:     make(chan Message, 16),
	}

	errCh := make(chan error, 3)
	go func() {
		<-ctx.Done()
		announceClosing(cfg.BeforeClose)
		_ = rw.Close()
	}()
	go func() { errCh <- state.readLoop(ctx) }()
	go func() { errCh <- state.probeLoop(ctx) }()
	go func() { errCh <- state.writeLoop(ctx) }()

	err := <-errCh
	cancel()
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return nil
	}
	return err
}

const closeNoticeBudget = 1500 * time.Millisecond

func announceClosing(notify func()) {
	if notify == nil {
		return
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		notify()
	}()
	select {
	case <-done:
	case <-time.After(closeNoticeBudget):
	}
}

type state struct {
	rw  io.ReadWriteCloser
	cfg Config
	now func() time.Time

	out chan Message

	mu           sync.Mutex
	pending      map[uint64]time.Time
	nextSeq      uint64
	failures     int
	stalled      int
	lastProgress uint64
	progressSeen bool
}

func (s *state) readLoop(ctx context.Context) error {
	for {
		raw, err := readFrame(s.rw)
		if err != nil {
			return readLoopErr(ctx, err)
		}
		msg, err := parseMessage(raw)
		if err != nil {
			return err
		}
		if err := s.handleReadMessage(ctx, msg); err != nil {
			return err
		}
	}
}

func readLoopErr(ctx context.Context, err error) error {
	if ctx.Err() != nil {
		return fmt.Errorf("read loop canceled: %w", ctx.Err())
	}
	return err
}

func (s *state) handleReadMessage(ctx context.Context, msg Message) error {
	switch msg.Type {
	case TypePing:
		return s.enqueuePong(ctx, msg)
	case TypePong:
		s.handlePong(msg)
		return nil
	case TypeClose:
		return ErrClosedByPeer
	default:
		return fmt.Errorf("%w: got %q", ErrUnexpectedMessage, msg.Type)
	}
}

func (s *state) enqueuePong(ctx context.Context, ping Message) error {
	err := s.enqueue(ctx, Message{
		Version:      ProtoVersion,
		Type:         TypePong,
		Seq:          ping.Seq,
		SentUnixNano: ping.SentUnixNano,
	})
	if err != nil {
		return readLoopErr(ctx, err)
	}
	return nil
}

func (s *state) probeLoop(ctx context.Context) error {
	ticker := time.NewTicker(s.cfg.Interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return fmt.Errorf("probe loop canceled: %w", ctx.Err())
		case <-ticker.C:
			if err := s.sendProbe(ctx); err != nil {
				return err
			}
		}
	}
}

func (s *state) sendProbe(ctx context.Context) error {
	now := s.now()
	// read outside the lock: both are caller-supplied code
	moved := s.peerSending()
	// a link we cannot send on is dead whatever comes back down it
	if s.cfg.SendStalled != nil && s.cfg.SendStalled() {
		if s.cfg.OnSendStalled != nil {
			s.cfg.OnSendStalled()
		}
		return fmt.Errorf("%w: the data plane stopped sending", ErrUnhealthy)
	}

	s.mu.Lock()
	timedOut := s.expireProbes(now)
	stalledNow := 0
	// `moved` alone is not enough to excuse a timeout
	if timedOut > 0 && moved && s.stalled < maxStalledProbes {
		s.stalled += timedOut
		stalledNow, timedOut = timedOut, 0
	}
	missedNow := timedOut
	s.failures += timedOut
	missed := s.failures
	if s.failures >= s.cfg.Failures {
		s.mu.Unlock()
		if missedNow > 0 && s.cfg.OnMissedPong != nil {
			s.cfg.OnMissedPong(missed)
		}
		if s.cfg.OnUnhealthy != nil {
			s.cfg.OnUnhealthy(missed)
		}
		return fmt.Errorf("%w: missed %d pong(s)", ErrUnhealthy, missed)
	}

	s.nextSeq++
	seq := s.nextSeq
	s.pending[seq] = now
	s.mu.Unlock()
	if missedNow > 0 && s.cfg.OnMissedPong != nil {
		s.cfg.OnMissedPong(missed)
	}
	if stalledNow > 0 && s.cfg.OnStalled != nil {
		s.cfg.OnStalled(stalledNow)
	}

	return s.enqueue(ctx, Message{
		Version:      ProtoVersion,
		Type:         TypePing,
		Seq:          seq,
		SentUnixNano: now.UnixNano(),
	})
}

// drops every ping that has waited longer than the timeout and reports how many
func (s *state) expireProbes(now time.Time) int {
	timedOut := 0
	for seq, sent := range s.pending {
		if now.Sub(sent) < s.cfg.Timeout {
			continue
		}
		delete(s.pending, seq)
		timedOut++
	}
	return timedOut
}

func (s *state) handlePong(msg Message) {
	now := s.now()

	s.mu.Lock()
	sent, ok := s.pending[msg.Seq]
	if ok {
		delete(s.pending, msg.Seq)
		s.failures = 0
		s.stalled = 0
	}
	s.mu.Unlock()

	if !ok || s.cfg.OnPong == nil {
		return
	}
	s.cfg.OnPong(Health{
		Seq:      msg.Seq,
		RTT:      now.Sub(sent),
		LastSeen: now,
	})
}

// reports whether the peer's payload counter has moved since the previous probe
func (s *state) peerSending() bool {
	if s.cfg.Progress == nil {
		return false
	}
	seen := s.cfg.Progress()
	s.mu.Lock()
	defer s.mu.Unlock()
	moved := s.progressSeen && seen != s.lastProgress
	s.lastProgress, s.progressSeen = seen, true
	return moved
}

func (s *state) enqueue(ctx context.Context, msg Message) error {
	select {
	case <-ctx.Done():
		return fmt.Errorf("enqueue canceled: %w", ctx.Err())
	case s.out <- msg:
		return nil
	}
}

func (s *state) writeLoop(ctx context.Context) error {
	for {
		select {
		case <-ctx.Done():
			return fmt.Errorf("write loop canceled: %w", ctx.Err())
		case msg := <-s.out:
			if err := writeFrame(s.rw, msg); err != nil {
				if ctx.Err() != nil {
					return fmt.Errorf("write loop canceled: %w", ctx.Err())
				}
				return err
			}
		}
	}
}

func parseMessage(raw []byte) (Message, error) {
	var msg Message
	if err := json.Unmarshal(raw, &msg); err != nil {
		return Message{}, fmt.Errorf("parse control message: %w", err)
	}
	if msg.Version != ProtoVersion {
		return Message{}, fmt.Errorf("%w: peer v%d, local v%d",
			ErrProtocolVersion, msg.Version, ProtoVersion)
	}
	if msg.Type != TypePing && msg.Type != TypePong && msg.Type != TypeClose {
		return Message{}, fmt.Errorf("%w: got %q", ErrUnexpectedMessage, msg.Type)
	}
	return msg, nil
}

// sends a best-effort graceful close notification on the control stream
func SendClose(w io.Writer) error {
	return writeFrame(w, Message{Version: ProtoVersion, Type: TypeClose})
}

func writeFrame(w io.Writer, msg Message) error {
	if err := framing.WriteJSON(w, msg, MaxMessageSize); err != nil {
		return fmt.Errorf("control: %w", err)
	}
	return nil
}

func readFrame(r io.Reader) ([]byte, error) {
	body, err := framing.ReadBytes(r, MaxMessageSize)
	if err != nil {
		return nil, fmt.Errorf("control: %w", err)
	}
	return body, nil
}
