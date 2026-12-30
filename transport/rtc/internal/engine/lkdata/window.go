package lkdata

import (
	"encoding/binary"
	"time"

	"github.com/pion/webrtc/v4"

	"github.com/crossloom/crossloom/transport/rtc/internal/relaywin"
)

// the relay window

const (
	// marks a window frame
	WindowTopic = "olcrtc.win"

	// and WindowEcho are the kinds of a window frame
	WindowMark byte = 1
	WindowEcho byte = 2

	// the version this package writes and the only one it reads
	windowVersion byte = 1
	// a version 1 frame, and only a frame of exactly this length is read as one
	windowFrameLen = 1 + 1 + 8 + 4

	// the most that may be in flight to one destination, where the leg is fast
	// enough to carry it (RelayHorizon)
	RelayWindow = 192 << 10
	// keeps a sender's view of a window within an eighth of it
	RelayMarkEvery = RelayWindow / 8
	// sizes each window for its leg (relaywin's Horizon)
	RelayHorizon   = 3 * time.Second
	RelayMinWindow = relaywin.DefaultMinWindow
	// a sender held this long since its last mark marks again
	RelayProbeAfter = time.Second
	// how often a held sender looks again, for the probe and the dead check
	RelayRetry = 250 * time.Millisecond
	// lets a destination go that has held a sender this long without an echo
	RelayDeadAfter = 120 * time.Second
	// how far past its window a destination may be before a datagram to it is
	// dropped
	DatagramSlack = 64 << 10

	// how often a destination's delivery rate and echo round trip go to the
	// debug log
	windowReportEvery = 5 * time.Second
	windowMarksKept   = 64
)

func DefaultRelayTiming() relaywin.Timing {
	return relaywin.Timing{
		Window:     RelayWindow,
		MarkEvery:  RelayMarkEvery,
		ProbeAfter: RelayProbeAfter,
		DeadAfter:  RelayDeadAfter,
		Retry:      RelayRetry,
		Horizon:    RelayHorizon,
		MinWindow:  RelayMinWindow,
	}
}

// a mark or an echo, as the wire carries it
type WindowFrame struct {
	Kind    byte
	Counter uint64
	Window  uint32
}

func (f WindowFrame) Encode() []byte {
	window := f.Window
	if window == 0 {
		window = RelayWindow
	}
	frame := make([]byte, windowFrameLen)
	frame[0] = windowVersion
	frame[1] = f.Kind
	binary.BigEndian.PutUint64(frame[2:10], f.Counter)
	binary.BigEndian.PutUint32(frame[10:], window)
	return frame
}

func ParseWindowFrame(frame []byte) (WindowFrame, bool) {
	if len(frame) != windowFrameLen || frame[0] != windowVersion {
		return WindowFrame{}, false
	}
	kind := frame[1]
	if kind != WindowMark && kind != WindowEcho {
		return WindowFrame{}, false
	}
	return WindowFrame{Kind: kind, Counter: binary.BigEndian.Uint64(frame[2:10])}, true
}

func (p *Plane) roomDest(dest []string) []string {
	if len(dest) > 0 {
		return dest
	}
	bound := p.Confirmed()
	if bound == "" || !p.InRoom(bound) {
		return nil
	}
	return []string{bound}
}

// the window a payload to dest counts against
func relayKey(dest []string) string {
	if len(dest) == 1 {
		return dest[0]
	}
	return ""
}

// relayKey, and no window for a participant the room has reported gone
func (p *Plane) windowKey(dest []string) string {
	key := relayKey(dest)
	if key != "" && p.hasLeft(key) {
		return ""
	}
	return key
}

// the epoch of the window a send to key belongs to, taken before the send waits
// for anything
func (p *Plane) relayEpoch(key string) uint64 {
	if key == "" {
		return 0
	}
	return p.win.Epoch(key)
}

// holds the caller while the window toward key is full
func (l *Lanes) AwaitRelayWindow(p *Plane, key string, epoch uint64) error {
	if key == "" {
		return nil
	}
	retry := p.win.Timing().Retry
	for {
		if p.Done() || l.closed() {
			return l.cfg.ErrClosed
		}
		if p.hasLeft(key) {
			return l.closedOr(p, l.cfg.ErrEnded)
		}
		wake := p.win.Wake(key)
		if p.win.Epoch(key) != epoch {
			return l.closedOr(p, l.cfg.ErrEnded)
		}
		ok, probe, counter := p.win.Room(key, time.Now())
		if probe {
			l.markRelay(p, key, counter)
		}
		if ok {
			return l.closedOr(p, nil)
		}
		timer := time.NewTimer(retry)
		select {
		case <-wake:
		case <-timer.C:
		case <-p.done:
		case <-l.cfg.Closing:
		}
		timer.Stop()
	}
}

// ErrClosed once the plane or the session has ended, and err otherwise
func (l *Lanes) closedOr(p *Plane, err error) error {
	if p.Done() || l.closed() {
		return l.cfg.ErrClosed
	}
	return err
}

// counts n bytes handed to the relay for key and, when a mark is due, sends it
func (l *Lanes) countRelayed(p *Plane, key string, n int) {
	if key == "" {
		return
	}
	if due, counter := p.win.Sent(key, n, time.Now()); due {
		l.markRelay(p, key, counter)
	}
}

// sends key a mark of counter, if key is someone this session marks
func (l *Lanes) markRelay(p *Plane, key string, counter uint64) {
	if !p.Marks(key) {
		return
	}
	p.noteMark(key, counter, time.Now())
	l.sendWindowFrame(p, key, WindowMark, counter)
}

// puts a mark or an echo on the reliable lane, to the one participant it is for
func (l *Lanes) sendWindowFrame(p *Plane, key string, kind byte, counter uint64) {
	dc := p.pubRel.Load()
	if dc == nil || dc.ReadyState() != webrtc.DataChannelStateOpen {
		return
	}
	to, ok := p.addresses([]string{key})
	if !ok {
		return
	}
	frame := WindowFrame{Kind: kind, Counter: counter}.Encode()
	_ = dc.Send(DataPacket(frame, WindowTopic, to, true).Marshal())
}

// takes a mark or an echo off the receive path
func (l *Lanes) handleWindowFrame(p *Plane, from string, byIdentity bool, payload []byte) {
	if !byIdentity || p.hasLeft(from) {
		return
	}
	frame, ok := ParseWindowFrame(payload)
	if !ok {
		return
	}
	if p.noteSpeaker(l.cfg.Prefix, from) {
		p.win.Arm(from)
	}
	switch frame.Kind {
	case WindowMark:
		l.sendWindowFrame(p, from, WindowEcho, frame.Counter)
	case WindowEcho:
		now := time.Now()
		if moved, turnedOn := p.win.ApplyEchoAt(from, frame.Counter, now); moved {
			p.noteEcho(l.cfg.Prefix, from, frame.Counter, turnedOn, now)
		}
	}
}

// the server's word that its session on peerID has ended (engine.PeerRetirer)
func (l *Lanes) RetirePeer(peerID string) {
	p := l.current()
	if p == nil {
		return
	}
	if key, ok := l.key(p, peerID); ok {
		p.win.Bump(key)
	}
}
