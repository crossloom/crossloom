package vp8channel

import "time"

const (
	// how often a capped lane whose cap holds data back raises the cap by a
	// quarter, while the peer answers
	defaultGrowEvery = 2 * time.Second
	// how far over its cap a lane's busiest second may go and still count as
	// having kept to it
	capObeyed = 1.25
	// the lowest cap, in bytes per second: a probe's worth a few times a second
	minPaceRate = 16 << 10
	// what a lane writes per second at most for its going dark not to be its
	// own doing
	quietRate = 4 * minPaceRate
	// how much credit a capped lane may bank, in time at its rate, so a lull
	// does not turn into a burst over the budget
	paceBurst = 50 * time.Millisecond
	// one bucket of the sent history: sentRate is the busiest four of them in a
	// row, a second, over the last sixteen
	paceQuarter = 250 * time.Millisecond
)

// caps what a data lane writes once the lane has been dark
type pace struct {
	// the cap in bytes per second, zero for none. credit is what may still go
	// now, refilled at rate since creditAt. held says the cap left data queued
	// since the cap last grew, at grownAt
	rate     float64
	credit   float64
	creditAt int64
	held     bool
	grownAt  int64
	// counts the bytes written in the last sixteen quarters of a second, the
	// newest beginning at sentAt
	sent   [16]int
	sentAt int64
}

// counts n bytes written at now, and takes them off the credit
func (s *pace) wrote(now int64, n int) {
	s.roll(now)
	s.sent[0] += n
	s.credit -= float64(n)
}

func (s *pace) roll(now int64) {
	for now-s.sentAt >= int64(paceQuarter) {
		copy(s.sent[1:], s.sent[:len(s.sent)-1])
		s.sent[0] = 0
		s.sentAt += int64(paceQuarter)
		if now-s.sentAt >= int64(len(s.sent))*int64(paceQuarter) {
			s.sent, s.sentAt = [len(s.sent)]int{}, now
		}
	}
}

// the bytes per second written over the busiest second of the last four
func (s *pace) sentRate(now int64) float64 {
	s.roll(now)
	window, busiest := 0, 0
	for i, n := range s.sent {
		window += n
		if i >= 4 {
			window -= s.sent[i-4]
		}
		busiest = max(busiest, window)
	}
	return float64(busiest)
}

// caps the lane at half of sent, the busiest second it wrote before it went
// dark, or of its cap if that was lower
func (s *pace) slow(now int64, sent, full float64) bool {
	if sent < max(quietRate, full/8) || (s.rate > 0 && sent <= s.rate*capObeyed) {
		return false
	}
	if s.rate > 0 {
		sent = min(sent, s.rate)
	}
	s.rate = max(sent/2, minPaceRate)
	s.credit, s.creditAt, s.held, s.grownAt = 0, now, false, now
	return true
}

// raises the cap by a quarter when it held data back for a whole grow interval
func (s *pace) grow(now int64, every time.Duration, full float64) bool {
	if s.rate == 0 || !s.held || now-s.grownAt < int64(every) {
		return false
	}
	s.rate += s.rate / 4
	if s.rate >= full {
		s.rate = 0
	}
	s.held, s.grownAt = false, now
	return true
}

// refills the credit up to now and reports how many bytes may go, or -1 without
// a cap
func (s *pace) allow(now int64) int {
	if s.rate == 0 {
		return -1
	}
	s.credit += s.rate * float64(now-s.creditAt) / float64(time.Second)
	s.credit = min(s.credit, max(s.rate*paceBurst.Seconds(), kcpMTU))
	s.creditAt = now
	return int(max(s.credit, 0))
}
