package protect

import (
	"context"
	"net"
)

// reports whether the host protector accepts a socket right now
func ProbeRoute() bool {
	if protector.Load() == nil {
		return true
	}
	lc := net.ListenConfig{Control: controlFunc}
	for _, network := range []string{"udp4", "udp6"} {
		conn, err := lc.ListenPacket(context.Background(), network, "")
		if err != nil {
			continue
		}
		_ = conn.Close()
		return true
	}
	return false
}
