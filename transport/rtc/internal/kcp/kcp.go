// package kcp is the arq protocol kcp (github.com/skywind3000/kcp) in one mode:
// a byte stream without a congestion window, whose acks leave at once
package kcp

import (
	"encoding/binary"
	"time"
)

const (
	Overhead = 24 // header of a segment

	CmdPush       = 81
	CmdAck        = 82
	cmdAskWindow  = 83
	CmdTellWindow = 84

	// both windows until told otherwise, in segments
	DefaultWindow = 32

	minRTO       = 30
	firstRTO     = 200
	maxRTO       = 60_000
	fastResend   = 2 // later acks that resend a segment
	firstProbe   = 500
	longestProbe = 120_000

	resentFast = ^uint32(0) // only the timer resends it now
)

type segment struct {
	sn, ts  uint32
	rto     uint32
	resend  uint32 // when
	skipped uint32 // acks of later segments
	sent    bool
	acked   bool
	data    []byte
}

type ack struct{ sn, ts uint32 }

// times are milliseconds, they and the sequence numbers wrap
type state struct {
	conv     uint32
	mtu      int
	interval uint32
	output   func([]byte) // the slice is reused

	sendWindow, recvWindow, peerWindow uint32

	queue    [][]byte  // not in the window yet
	inflight []segment // consecutive, from una
	una, nxt uint32

	next    uint32 // expected
	early   map[uint32][]byte
	ready   [][]byte
	acks    []ack
	tell    bool // the window has opened
	ask     bool
	probeAt uint32
	probe   uint32

	srtt, rttvar int32
	rto          uint32

	buf []byte
}

var epoch = time.Now()

func now() uint32 { return uint32(time.Since(epoch).Milliseconds()) }

func after(a, b uint32) int32 { return int32(a - b) }

func (k *state) mss() int { return k.mtu - Overhead }

// segments that wait for an ack or for the window
func (k *state) waiting() int { return len(k.inflight) + len(k.queue) }

func (k *state) send(p []byte) {
	if n := len(k.queue); n > 0 {
		last := k.queue[n-1]
		room := min(k.mss()-len(last), len(p))
		k.queue[n-1] = append(last, p[:room]...)
		p = p[room:]
	}
	for len(p) > 0 {
		n := min(len(p), k.mss())
		k.queue = append(k.queue, append(make([]byte, 0, k.mss()), p[:n]...))
		p = p[n:]
	}
}

func (k *state) recv(p []byte) int {
	full := len(k.ready) >= int(k.recvWindow)
	n := 0
	for n < len(p) && len(k.ready) > 0 {
		c := copy(p[n:], k.ready[0])
		n += c
		if k.ready[0] = k.ready[0][c:]; len(k.ready[0]) == 0 {
			k.ready[0] = nil
			k.ready = k.ready[1:]
		}
	}
	k.order()
	if full && len(k.ready) < int(k.recvWindow) {
		k.tell = true
	}
	return n
}

// moves what is next in order to the reader, up to the window
func (k *state) order() {
	for len(k.ready) < int(k.recvWindow) {
		p, ok := k.early[k.next]
		if !ok {
			return
		}
		delete(k.early, k.next)
		k.next++
		if len(p) > 0 {
			k.ready = append(k.ready, p)
		}
	}
}

func (k *state) input(p []byte) {
	acked, moved := false, false
	var latest uint32
	for len(p) >= Overhead {
		cmd := p[4]
		window := binary.LittleEndian.Uint16(p[6:])
		ts := binary.LittleEndian.Uint32(p[8:])
		sn := binary.LittleEndian.Uint32(p[12:])
		una := binary.LittleEndian.Uint32(p[16:])
		n := binary.LittleEndian.Uint32(p[20:])
		if binary.LittleEndian.Uint32(p) != k.conv || uint64(n) > uint64(len(p)-Overhead) {
			break
		}
		data := p[Overhead : Overhead+n]
		p = p[Overhead+n:]

		k.peerWindow = uint32(window)
		if k.ackedTo(una) {
			moved = true
		}
		switch cmd {
		case CmdAck:
			if k.ackedOne(sn, ts) {
				moved = true
			}
			acked, latest = true, ts
		case CmdPush:
			if after(sn, k.next+k.recvWindow) < 0 {
				k.acks = append(k.acks, ack{sn, ts})
				if _, dup := k.early[sn]; !dup && after(sn, k.next) >= 0 {
					k.early[sn] = append([]byte(nil), data...)
					k.order()
				}
			}
		case cmdAskWindow:
			k.tell = true
		case CmdTellWindow:
		default:
			return
		}
	}
	if acked {
		if rtt := after(now(), latest); rtt >= 0 {
			k.measured(rtt)
		}
	}
	if moved {
		k.flush(true)
	} else if len(k.acks) > 0 {
		k.flush(false)
	}
}

func (k *state) ackedTo(una uint32) bool {
	n := after(una, k.una)
	if n <= 0 || int(n) > len(k.inflight) {
		return false
	}
	clear(k.inflight[:n])
	k.inflight = k.inflight[n:]
	k.una = una
	return true
}

// true if a segment before sn is due for a fast resend
func (k *state) ackedOne(sn, ts uint32) bool {
	at := after(sn, k.una)
	if at < 0 || int(at) >= len(k.inflight) {
		return false
	}
	k.inflight[at].acked = true
	k.inflight[at].data = nil
	due := false
	for i := range k.inflight[:at] {
		s := &k.inflight[i]
		if s.skipped != resentFast && after(s.ts, ts) <= 0 {
			s.skipped++
			due = due || s.skipped >= fastResend
		}
	}
	return due
}

func (k *state) measured(rtt int32) {
	if k.srtt == 0 {
		k.srtt, k.rttvar = rtt, rtt/2
	} else {
		d := rtt - k.srtt
		k.srtt += d >> 3
		if d < 0 {
			d = -d
		}
		if rtt < k.srtt-k.rttvar {
			k.rttvar += (d - k.rttvar) >> 5
		} else {
			k.rttvar += (d - k.rttvar) >> 2
		}
	}
	rto := uint32(k.srtt) + max(k.interval, uint32(k.rttvar)<<2)
	k.rto = min(max(minRTO, rto), maxRTO)
}

// sends acks and, if all, what is new or due again. returns the milliseconds
// until it has to run again
func (k *state) flush(all bool) uint32 {
	window := uint16(max(int(k.recvWindow)-len(k.ready), 0))
	b := k.buf[:0]
	put := func(cmd byte, sn, ts uint32, data []byte) {
		if len(b)+Overhead+len(data) > k.mtu {
			k.output(b)
			b = b[:0]
		}
		b = binary.LittleEndian.AppendUint32(b, k.conv)
		b = append(b, cmd, 0)
		b = binary.LittleEndian.AppendUint16(b, window)
		b = binary.LittleEndian.AppendUint32(b, ts)
		b = binary.LittleEndian.AppendUint32(b, sn)
		b = binary.LittleEndian.AppendUint32(b, k.next)
		b = binary.LittleEndian.AppendUint32(b, uint32(len(data)))
		b = append(b, data...)
	}

	for i, a := range k.acks {
		// una covers the rest
		if after(a.sn, k.next) >= 0 || i == len(k.acks)-1 {
			put(CmdAck, a.sn, a.ts, nil)
		}
	}
	k.acks = k.acks[:0]

	t := now()
	if k.peerWindow != 0 {
		k.probe = 0
	} else if k.probe == 0 {
		k.probe = firstProbe
		k.probeAt = t + k.probe
	} else if after(t, k.probeAt) >= 0 {
		k.probe = min(k.probe+k.probe/2, longestProbe)
		k.probeAt = t + k.probe
		k.ask = true
	}
	if k.ask {
		put(cmdAskWindow, 0, 0, nil)
	}
	if k.tell {
		put(CmdTellWindow, 0, 0, nil)
	}
	k.ask, k.tell = false, false

	fresh := false
	for len(k.queue) > 0 && len(k.inflight) < int(min(k.sendWindow, k.peerWindow)) {
		k.inflight = append(k.inflight, segment{sn: k.nxt, data: k.queue[0]})
		k.queue[0] = nil
		k.queue = k.queue[1:]
		k.nxt++
		fresh = true
	}

	again := k.interval
	if all {
		for i := range k.inflight {
			s := &k.inflight[i]
			if s.acked {
				continue
			}
			send := true
			switch {
			case !s.sent:
				s.sent = true
				s.rto = k.rto
			case s.skipped != resentFast && (s.skipped >= fastResend || s.skipped > 0 && !fresh):
				s.skipped = resentFast
				s.rto = k.rto
			case after(t, s.resend) >= 0:
				s.skipped = 0
				s.rto = min(s.rto+k.rto/2, maxRTO)
			default:
				send = false
			}
			if send {
				t = now()
				s.ts = t
				s.resend = t + s.rto
				put(CmdPush, s.sn, s.ts, s.data)
			}
			if left := after(s.resend, t); left > 0 {
				again = min(again, uint32(left))
			}
		}
	}
	if len(b) > 0 {
		k.output(b)
	}
	k.buf = b
	return again
}
