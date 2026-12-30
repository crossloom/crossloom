package bitrix24

import (
	"sync"
	"time"
)

const (
	paceFirst = time.Second
	paceMax   = time.Minute
	// how long a join has to hold for the pace to start over
	heldFor = 5 * time.Minute
	// how long a join has to hold not to count as a failure
	shortJoin = 10 * time.Second
)

// spaces failed rejoins, doubling from a second to a minute
type pace struct {
	now func() time.Time

	mu       sync.Mutex
	failures int
	joinedAt time.Time
}

// the start of a rejoin: after a join that held, the count starts over
func (p *pace) begin() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.joinedAt.IsZero() {
		return false
	}
	held := p.now().Sub(p.joinedAt)
	p.joinedAt = time.Time{}
	if held >= heldFor {
		p.failures = 0
	}
	return held < shortJoin
}

func (p *pace) joined() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.joinedAt = p.now()
}

// counts one failure and returns how long to wait after it
func (p *pace) wait(int) time.Duration {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.failures++
	d := paceFirst
	for i := 1; i < p.failures && d < paceMax; i++ {
		d *= 2
	}
	return min(d, paceMax)
}

func (p *pace) count() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.failures
}
