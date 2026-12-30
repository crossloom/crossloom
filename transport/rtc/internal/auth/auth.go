// package auth defines how room credentials are produced for an engine
package auth

import (
	"context"
	"errors"
	"sync"

	"github.com/crossloom/crossloom/transport/rtc/internal/protect"
)

var (
	ErrRoomIDRequired = errors.New("room ID required")
)

// carry everything an engine needs to connect to an SFU
type Credentials struct {
	URL   string
	Token string
	Extra map[string]string
}

type Config struct {
	// the user-facing room link (e.g. https://telemost.yandex.ru/j/123)
	RoomURL string
	// the display name to register with
	Name string
	// an optional pre-issued account token
	Token     string
	DNSServer string
	Resolver  protect.Lookup
	// the ICE mode a room link without a hint of its own takes (roomhint:
	// "udp", "tcp" or "both")
	DefaultICE string
}

type Provider interface {
	// reports which engine this auth provider feeds
	Engine() string
	// returns the well-known service URL for this provider (e.g.
	// "https://telemost.yandex.ru")
	DefaultServiceURL() string
	// obtains credentials for the given room
	Issue(ctx context.Context, cfg Config) (Credentials, error)
}

var (
	registryMu sync.RWMutex
	registry   = make(map[string]Provider)
)

func Register(name string, p Provider) {
	registryMu.Lock()
	defer registryMu.Unlock()

	registry[name] = p
}
