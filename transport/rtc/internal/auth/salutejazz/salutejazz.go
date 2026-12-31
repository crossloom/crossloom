package salutejazz

import (
	"context"
	"net/http"

	"github.com/crossloom/crossloom/transport/rtc/internal/auth"
	"github.com/crossloom/crossloom/transport/rtc/internal/protect"
)

// produces salutejazz engine credentials for the SaluteJazz (Sber) service
type Provider struct {
	apiBase string
}

// returns a SaluteJazz auth provider using the default API base
func New() Provider { return Provider{} }

// reports which engine consumes credentials from this auth provider
func (Provider) Engine() string { return "salutejazz" }

func (Provider) DefaultServiceURL() string { return defaultAPIBase }

// builds an HTTP client routed through the protected resolver for cfg, falling
// back to protect.NewResolver(cfg.DNSServer) when cfg.Resolver is unset
func (p Provider) newClient(cfg auth.Config) *http.Client {
	resolver := cfg.Resolver
	if resolver == nil {
		resolver = protect.NewResolver(cfg.DNSServer)
	}
	return protect.NewHTTPClient(resolver)
}

// runs the SaluteJazz join flow for an existing room and returns salutejazz
// engine credentials
func (p Provider) Issue(ctx context.Context, cfg auth.Config) (auth.Credentials, error) {
	code, password, err := splitRoomRef(cfg.RoomURL)
	if err != nil {
		return auth.Credentials{}, err
	}

	client := p.newClient(cfg)

	connectorURL, err := p.preconnect(ctx, client, code, password)
	if err != nil {
		return auth.Credentials{}, err
	}
	if connectorURL == "" {
		connectorURL = defaultConnectorURL
	}

	return auth.Credentials{
		URL:   connectorURL,
		Token: password,
		Extra: map[string]string{"roomID": code},
	}, nil
}
