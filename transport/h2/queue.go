package h2

import (
	"bytes"
	"context"
	"net"
	"os"
	"sync"
	"time"

	"github.com/crossloom/crossloom/transport/internal/deadline"
)

// queue has the bytes of one direction between a stream and the requests
type queue struct {
	mu              sync.Mutex
	cond            *sync.Cond
	buf             bytes.Buffer
	max             int
	end             error // after buf
	dead            error // at once
	readBy, writeBy deadline.Deadline
}

func newQueue(max int) *queue {
	q := &queue{max: max}
	q.cond = sync.NewCond(&q.mu)
	return q
}

func (q *queue) Write(p []byte) (n int, err error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	for {
		switch {
		case q.dead != nil:
			return n, q.dead
		case q.end != nil:
			return n, net.ErrClosed
		case q.writeBy.Expired:
			return n, os.ErrDeadlineExceeded
		case len(p) == 0:
			return n, nil
		}
		if k := min(len(p), q.max-q.buf.Len()); k > 0 {
			q.buf.Write(p[:k])
			n, p = n+k, p[k:]
			q.cond.Broadcast()
			continue
		}
		q.cond.Wait()
	}
}

func (q *queue) Read(p []byte) (int, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	for {
		switch {
		case q.dead != nil:
			return 0, q.dead
		case q.readBy.Expired:
			return 0, os.ErrDeadlineExceeded
		case len(p) == 0:
			return 0, nil
		case q.buf.Len() > 0:
			q.cond.Broadcast()
			defer q.shrink()
			return q.buf.Read(p)
		case q.end != nil:
			return 0, q.end
		}
		q.cond.Wait()
	}
}

// a silent stream holds no memory
func (q *queue) shrink() {
	if q.buf.Len() == 0 && (q.end != nil || q.buf.Cap() > 64<<10) {
		q.buf = bytes.Buffer{}
	}
}

// put does not wait for room
func (q *queue) put(p []byte) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.dead == nil && q.end == nil {
		q.buf.Write(p)
		q.cond.Broadcast()
	}
}

// room waits until there is some and ready is true
func (q *queue) room(ctx context.Context, ready func() bool) error {
	defer context.AfterFunc(ctx, q.wake)()
	q.mu.Lock()
	defer q.mu.Unlock()
	for (q.buf.Len() > q.max || !ready()) && q.dead == nil && ctx.Err() == nil {
		q.cond.Wait()
	}
	return ctx.Err()
}

// take waits for up to max bytes. it returns the end of the queue once there is
// nothing before it, and nothing at all when ctx ends
func (q *queue) take(ctx context.Context, max int) ([]byte, error) {
	defer context.AfterFunc(ctx, q.wake)()
	q.mu.Lock()
	defer q.mu.Unlock()
	for {
		switch {
		case q.dead != nil:
			return nil, q.dead
		case ctx.Err() != nil:
			return nil, nil
		case q.buf.Len() > 0:
			p := bytes.Clone(q.buf.Next(max))
			q.shrink()
			q.cond.Broadcast()
			return p, nil
		case q.end != nil:
			return nil, q.end
		}
		q.cond.Wait()
	}
}

func (q *queue) wake() {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.cond.Broadcast()
}

// finish lets the rest be read before err
func (q *queue) finish(err error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.end == nil {
		q.end = err
	}
	q.cond.Broadcast()
}

func (q *queue) kill(err error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.dead == nil {
		q.dead = err
		q.buf = bytes.Buffer{}
	}
	q.readBy.Stop()
	q.writeBy.Stop()
	q.cond.Broadcast()
}

// a stream made of two queues
type pipes struct {
	in, out *queue
}

func (p *pipes) Read(b []byte) (int, error)  { return p.in.Read(b) }
func (p *pipes) Write(b []byte) (int, error) { return p.out.Write(b) }

func (p *pipes) SetReadDeadline(t time.Time) error {
	p.in.readBy.Set(p.in.cond, t)
	return nil
}

func (p *pipes) SetWriteDeadline(t time.Time) error {
	p.out.writeBy.Set(p.out.cond, t)
	return nil
}

func (p *pipes) SetDeadline(t time.Time) error {
	_ = p.SetReadDeadline(t)
	return p.SetWriteDeadline(t)
}

func (q *queue) killed() error {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.dead
}

func (q *queue) ended() bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.end != nil
}
