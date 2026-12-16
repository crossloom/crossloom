//go:build !linux

package core

import (
	"context"
	"net"
	"sync/atomic"
)

// splice is linux only
func bulk(context.Context, net.Conn, net.Conn, *atomic.Uint64, meter, bool) (bool, error) {
	return false, nil
}
