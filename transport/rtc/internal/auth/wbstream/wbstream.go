package wbstream

import (
	"context"

	"github.com/crossloom/crossloom/transport/rtc/internal/auth"
	"github.com/crossloom/crossloom/transport/rtc/internal/logger"
	"github.com/crossloom/crossloom/transport/rtc/internal/protect"
)

// produces LiveKit credentials for the WB Stream service
type Provider struct {
	apiBase string
}

// reports which engine consumes credentials from this auth provider
func (Provider) Engine() string { return "livekit" }

func (Provider) DefaultServiceURL() string { return defaultAPIURL }

// runs the WB Stream auth flow and returns LiveKit credentials
func (p Provider) Issue(ctx context.Context, cfg auth.Config) (auth.Credentials, error) {
	if cfg.RoomURL == "" || cfg.RoomURL == "any" {
		return auth.Credentials{}, auth.ErrRoomIDRequired
	}
	resolver := cfg.Resolver
	if resolver == nil {
		resolver = protect.NewResolver(cfg.DNSServer)
	}
	// one client for the whole flow: the three calls hit the same host
	client := protect.NewHTTPClient(resolver)

	accessToken := cfg.Token
	if accessToken == "" {
		guest, err := p.registerGuest(ctx, client, cfg.Name)
		if err != nil {
			return auth.Credentials{}, err
		}
		accessToken = guest
		// never log the token itself: it is a bearer credential for the account
		// and these logs routinely end up in bug reports
		logger.Infof("wbstream: obtained guest access token (%d bytes), "+
			"reuse it as token to keep this identity", len(accessToken))
	}

	roomID := cfg.RoomURL
	if err := p.joinRoom(ctx, client, accessToken, roomID); err != nil {
		return auth.Credentials{}, err
	}

	tok, err := p.getToken(ctx, client, accessToken, roomID, cfg.Name)
	if err != nil {
		return auth.Credentials{}, err
	}

	url := tok.ServerURL
	if url == "" {
		url = defaultWSURL
	}

	return auth.Credentials{
		URL:   url,
		Token: tok.RoomToken,
		Extra: map[string]string{"roomID": roomID},
	}, nil
}
