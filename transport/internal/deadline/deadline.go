// package deadline is a deadline for those who wait on a sync.Cond
package deadline

import (
	"sync"
	"time"
)

// Deadline is used under the lock of the condition
type Deadline struct {
	Expired bool
	timer   *time.Timer
}

func (d *Deadline) Stop() {
	if d.timer != nil {
		d.timer.Stop()
		d.timer = nil
	}
}

// Set wakes the waiters when t comes. it takes the lock itself
func (d *Deadline) Set(c *sync.Cond, t time.Time) {
	c.L.Lock()
	defer c.L.Unlock()
	d.Stop()
	d.Expired = false
	if t.IsZero() {
		return
	}
	left := time.Until(t)
	if left <= 0 {
		d.Expired = true
		c.Broadcast()
		return
	}
	var timer *time.Timer
	timer = time.AfterFunc(left, func() {
		c.L.Lock()
		defer c.L.Unlock()
		if d.timer == timer {
			d.Expired = true
			c.Broadcast()
		}
	})
	d.timer = timer
}
