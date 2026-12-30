// package tunnelcore implements shared tunnel session infrastructure
package tunnelcore

import (
	"fmt"
	"time"

	"github.com/crossloom/crossloom/transport/rtc/internal/mux"

	"github.com/crossloom/crossloom/transport/rtc/internal/crypto"
	"github.com/crossloom/crossloom/transport/rtc/internal/muxconn"
	"github.com/crossloom/crossloom/transport/rtc/internal/protect"
	"github.com/crossloom/crossloom/transport/rtc/internal/runtime"
	"github.com/crossloom/crossloom/transport/rtc/internal/transport"
)

// tunnel CONNECT reply bytes are SOCKS5 REP values sent before any payload
const ()

// binds a sealed datagram to the UDP relay so a record lifted from the lossy
// lane can never be replayed into the byte stream, or the other way round
const UDPRecordAAD = "olcrtc/udp/v1"

// creates shared directional tunnel keys and adds the role to errors
func SetupKeySet(keyHex string, role crypto.Role) (*crypto.KeySet, error) {
	keys, err := runtime.SetupKeySet(keyHex, role)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", role, err)
	}
	return keys, nil
}

// returns the supplied resolver or a protected resolver for dnsServer
func Resolver(resolver protect.Lookup, dnsServer string) protect.Lookup {
	if resolver != nil {
		return resolver
	}
	return protect.NewResolver(dnsServer)
}

// forwards one transport frame to conn when a session is installed
func PushData(conn *muxconn.Conn, data []byte) {
	if conn != nil {
		conn.Push(data)
	}
}

// asks transports that latch a peer epoch to forget it
func ResetPeer(tr transport.Transport) {
	if resetter, ok := tr.(transport.PeerResetter); ok {
		resetter.ResetPeer()
	}
}

func NotifyControlClose(stream *mux.Stream) {
	if stream == nil {
		return
	}
	_ = stream.SetWriteDeadline(time.Now().Add(2 * time.Second))
	if err := SendControlClose(stream); err == nil {
		time.Sleep(200 * time.Millisecond)
	}
	_ = stream.SetWriteDeadline(time.Time{})
	_ = stream.CloseWrite()
}
