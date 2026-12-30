package client

import (
	"context"
	"sync"
)

// names the one attempt that is re-establishing the session
type recovery struct {
	mu   sync.Mutex
	gen  uint64
	stop context.CancelFunc
}

func (r *recovery) generation() uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.gen
}

// stops the current owner and makes the caller the owner
func (r *recovery) take(ctx context.Context) (context.Context, uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.takeLocked(ctx)
}

// take for a caller that acts only if nothing has taken over since generation
// expect. owned says the caller is the owner of that generation, renewing its
// own turn
func (r *recovery) takeIf(ctx context.Context, expect uint64, owned bool) (context.Context, uint64, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.gen != expect || (r.stop != nil && !owned) {
		return nil, 0, false
	}
	run, gen := r.takeLocked(ctx)
	return run, gen, true
}

func (r *recovery) takeLocked(ctx context.Context) (context.Context, uint64) {
	if r.stop != nil {
		r.stop()
	}
	r.gen++
	run, stop := context.WithCancel(ctx)
	r.stop = stop
	return run, r.gen
}

// ends owner gen's context once it is done; an owner that was taken over has
// had it ended already
func (r *recovery) release(gen uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.gen == gen && r.stop != nil {
		r.stop()
		r.stop = nil
	}
}
