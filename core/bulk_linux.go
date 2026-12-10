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
	// the most one splice call moves; counters, rate limits and quotas
	// apply between chunks
	bulkChunk = 1 << 20
	// how long a chunk waits for input before going back to plain copying,
	// so counters stay current on a stream that pauses
	bulkWait = 50 * time.Millisecond
)

// splice(2) between two kernel tcp sockets: the data never enters user space.
// returns at eof, on a pause or on failure; (false, nil) hands the stream back
// to pipe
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
