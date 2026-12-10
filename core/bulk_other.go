//go:build !linux

package core

import (
	"context"
	"net"
	"sync/atomic"
)

// bulk is only implemented where the kernel can splice between sockets.
func bulk(context.Context, net.Conn, net.Conn, *atomic.Uint64, meter, bool) (bool, error) {
	return false, nil
}
