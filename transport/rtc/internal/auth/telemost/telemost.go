package telemost

import (
	"context"
	"fmt"
	"strings"

	"github.com/crossloom/crossloom/transport/rtc/internal/auth"
	"github.com/crossloom/crossloom/transport/rtc/internal/protect"
)

const roomURLPrefix = "https://telemost.yandex.ru/j/"

// produces Goolom credentials for the Yandex Telemost service
type Provider struct {
	apiBase string
}

// reports which engine consumes credentials from this auth provider
func (Provider) Engine() string { return "goolom" }

func (Provider) DefaultServiceURL() string { return "https://telemost.yandex.ru" }

// fetches connection info for a Telemost room and returns engine credentials
func (p Provider) Issue(ctx context.Context, cfg auth.Config) (auth.Credentials, error) {
	if cfg.RoomURL == "" {
		return auth.Credentials{}, auth.ErrRoomIDRequired
	}
	roomURL := cfg.RoomURL
	if !strings.HasPrefix(roomURL, "https://") {
		roomURL = roomURLPrefix + roomURL
	}
	resolver := cfg.Resolver
	if resolver == nil {
		resolver = protect.NewResolver(cfg.DNSServer)
	}
	info, err := p.connectionInfo(ctx, protect.NewHTTPClient(resolver), roomURL, cfg.Name)
	if err != nil {
		return auth.Credentials{}, fmt.Errorf("get connection info: %w", err)
	}
	return auth.Credentials{
		URL:   info.ClientConfig.MediaServerURL,
		Token: info.PeerID,
		Extra: map[string]string{
			"roomID":           info.RoomID,
			"credentials":      info.Credentials,
			"roomURL":          roomURL,
			"telemetryReferer": roomURL,
		},
	}, nil
}
