package core

import (
	"context"
	"errors"
	"io"
	"net"
	"os"
	"sync/atomic"
	"time"
)

const (
	// bulkChunk is how much one splice call may move. Counters, rate
	// limits and quotas are applied between chunks.
	bulkChunk = 1 << 20
	// bulkWait is how long a chunk waits for more input before the
	// connection goes back to ordinary copying. It keeps counters current
	// on a stream that pauses.
	bulkWait = 50 * time.Millisecond
)

// bulk moves src to dst with splice(2) when both are kernel TCP sockets,
// so the data never enters user space. It returns when the stream ends
// (eof), pauses or fails; (false, nil) hands the stream back to pipe.
func bulk(ctx context.Context, dst, src net.Conn, n *atomic.Uint64, mt meter, down bool) (eof bool, err error) {
	d, s := rawTCP(dst, false), rawTCP(src, true)
	if d == nil || s == nil {
		return false, nil
	}
	for {
		chunk := mt.allow(bulkChunk, down)
		if chunk == 0 {
			return false, nil // pipe reports the quota on the next read
		}
		lr := io.LimitedReader{R: s, N: int64(chunk)}
		_ = s.SetReadDeadline(time.Now().Add(bulkWait))
		moved, err := d.ReadFrom(&lr)
		_ = s.SetReadDeadline(time.Time{})
		if moved > 0 {
			n.Add(uint64(moved))
			if terr := mt.take(ctx, int(moved), down); terr != nil {
				return false, terr
			}
		}
		switch {
		case errors.Is(err, os.ErrDeadlineExceeded):
			return false, nil
		case err != nil:
			return false, err
		case lr.N > 0:
			return true, nil
		}
	}
}
