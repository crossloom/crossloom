// package builtin wires the built-in auth providers to their engines and
// registers a name-keyed factory that transports use to obtain an
// engine.Session
package builtin

import (
	"context"
	"errors"
	"fmt"
	"net/netip"
	"sync"

	"github.com/crossloom/crossloom/transport/rtc/internal/auth"
	authBitrix24 "github.com/crossloom/crossloom/transport/rtc/internal/auth/bitrix24"
	authDion "github.com/crossloom/crossloom/transport/rtc/internal/auth/dion"
	authJitsi "github.com/crossloom/crossloom/transport/rtc/internal/auth/jitsi"
	authKtalk "github.com/crossloom/crossloom/transport/rtc/internal/auth/ktalk"
	authMaxCalls "github.com/crossloom/crossloom/transport/rtc/internal/auth/maxcalls"
	authMtsLink "github.com/crossloom/crossloom/transport/rtc/internal/auth/mtslink"
	authSaluteJazz "github.com/crossloom/crossloom/transport/rtc/internal/auth/salutejazz"
	authTelemost "github.com/crossloom/crossloom/transport/rtc/internal/auth/telemost"
	authVKCalls "github.com/crossloom/crossloom/transport/rtc/internal/auth/vkcalls"
	authVkTeams "github.com/crossloom/crossloom/transport/rtc/internal/auth/vkteams"
	authWBStream "github.com/crossloom/crossloom/transport/rtc/internal/auth/wbstream"
	"github.com/crossloom/crossloom/transport/rtc/internal/engine"
	engineBitrix24 "github.com/crossloom/crossloom/transport/rtc/internal/engine/bitrix24"
	engineDion "github.com/crossloom/crossloom/transport/rtc/internal/engine/dion"
	"github.com/crossloom/crossloom/transport/rtc/internal/engine/goolom"
	engineJitsi "github.com/crossloom/crossloom/transport/rtc/internal/engine/jitsi"
	engineMaxCalls "github.com/crossloom/crossloom/transport/rtc/internal/engine/maxcalls"
	engineMtsLink "github.com/crossloom/crossloom/transport/rtc/internal/engine/mtslink"
	engineSaluteJazz "github.com/crossloom/crossloom/transport/rtc/internal/engine/salutejazz"
	engineVKCalls "github.com/crossloom/crossloom/transport/rtc/internal/engine/vkcalls"
	"github.com/crossloom/crossloom/transport/rtc/internal/protect"
)

// used by the "none" provider when the config does not name an engine
// explicitly
const defaultDirectEngine = "livekit"

var ErrProviderNotFound = errors.New("auth provider not found")

var ErrAuthFailed = errors.New("auth provider rejected the request")

type Config struct {
	RoomURL             string
	Name                string
	OnData              func([]byte)
	OnPeerData          func(peerID string, data []byte)
	OnDatagram          func([]byte)
	OnPeerDatagram      func(peerID string, data []byte)
	DNSServer           string
	Resolver            protect.Lookup
	DTLSProfile         engine.DTLSProfile
	ICELocalIP          netip.Addr
	ICEUDPPorts         engine.PortRange
	RequireTargetedPeer bool
	// true when the transport serves many peers
	ServerSide bool
	// URL, Token are honoured only for the "none" provider (direct engine
	// access)
	Engine string
	URL    string
	Token  string
	// an optional pre-issued account token forwarded to the auth provider so it
	// can act as that account instead of running its guest flow (e.g. a WB
	// Stream account token)
	ProviderToken string
	HostPair      auth.HostPair
	GuestFile     string
	// the ICE mode for a room link without a hint of its own, handed to the
	// auth provider (auth.Config.DefaultICE)
	DefaultICE string
}

// creates an engine session for a given provider
type Factory func(ctx context.Context, cfg Config) (engine.Session, error)

var (
	registryMu sync.RWMutex
	registry   = map[string]Factory{}
)

func Register(name string, f Factory) {
	registryMu.Lock()
	defer registryMu.Unlock()

	registry[name] = f
}

// looks up the provider factory and creates an engine session
func Open(ctx context.Context, name string, cfg Config) (engine.Session, error) {
	registryMu.RLock()
	factory, ok := registry[name]
	registryMu.RUnlock()

	if !ok {
		return nil, fmt.Errorf("%w: %q", ErrProviderNotFound, name)
	}

	return factory(ctx, cfg)
}

func RegisterDefaults() {
	registerLivekitEngine()
	engine.Register("goolom", goolom.New)
	engine.Register("jitsi", engineJitsi.New)
	engine.Register("salutejazz", engineSaluteJazz.New)
	engine.Register("vkcalls", engineVKCalls.New)
	engine.Register("vkteams", engineVKCalls.NewTeams)
	engine.Register("mtslink", engineMtsLink.New)
	engine.Register("dion", engineDion.New)
	engine.Register("max", engineMaxCalls.New)
	engine.Register("bitrix24", engineBitrix24.New)
	register("wbstream", authWBStream.Provider{})
	register("telemost", authTelemost.Provider{})
	register("jitsi", authJitsi.Provider{})
	register("salutejazz", authSaluteJazz.New())
	register("vkcalls", authVKCalls.New())
	register("vkteams", authVkTeams.New())
	register("myteam", authVkTeams.New())
	register("mtslink", authMtsLink.New())
	register("dion", authDion.New())
	register("ktalk", authKtalk.New())
	register("max", authMaxCalls.Provider{})
	register("bitrix24", authBitrix24.New())
	register("none", nil)
}

func register(name string, provider auth.Provider) {
	if provider != nil {
		auth.Register(name, provider)
	}
	Register(name, func(ctx context.Context, cfg Config) (engine.Session, error) {
		engineName, creds, refresh, err := resolveCredentials(ctx, provider, cfg)
		if err != nil {
			return nil, err
		}

		sess, err := engine.New(ctx, engineName, engineConfig(cfg, creds, refresh))
		if err != nil {
			return nil, fmt.Errorf("engine new: %w", err)
		}

		return sess, nil
	})
}

// the engine's config for a session of cfg with creds
func engineConfig(
	cfg Config, creds engine.Credentials, refresh func(context.Context) (engine.Credentials, error),
) engine.Config {
	return engine.Config{
		URL:                 creds.URL,
		Token:               creds.Token,
		Extra:               creds.Extra,
		Name:                cfg.Name,
		OnData:              cfg.OnData,
		OnPeerData:          cfg.OnPeerData,
		OnDatagram:          cfg.OnDatagram,
		OnPeerDatagram:      cfg.OnPeerDatagram,
		DNSServer:           cfg.DNSServer,
		Resolver:            cfg.Resolver,
		DTLSProfile:         cfg.DTLSProfile,
		ICELocalIP:          cfg.ICELocalIP,
		ICEUDPPorts:         cfg.ICEUDPPorts,
		RequireTargetedPeer: cfg.RequireTargetedPeer,
		ServerSide:          cfg.ServerSide,
		Refresh:             refresh,
	}
}

// returns the engine to build, the credentials to build it with and, for
// auth-backed providers, a callback that re-issues them when the engine needs
// to reconnect with fresh ones
func resolveCredentials(
	ctx context.Context,
	provider auth.Provider,
	cfg Config,
) (string, engine.Credentials, func(context.Context) (engine.Credentials, error), error) {
	if provider == nil {
		engineName := cfg.Engine
		if engineName == "" {
			engineName = defaultDirectEngine
		}

		return engineName, engine.Credentials{URL: cfg.URL, Token: cfg.Token}, nil, nil
	}

	authCfg := auth.Config{
		RoomURL:    cfg.RoomURL,
		Name:       cfg.Name,
		Token:      cfg.ProviderToken,
		DNSServer:  cfg.DNSServer,
		Resolver:   cfg.Resolver,
		DefaultICE: cfg.DefaultICE,
		HostPair:   cfg.HostPair,
		GuestFile:  cfg.GuestFile,
	}

	issue := func(ctx context.Context) (engine.Credentials, error) {
		creds, err := provider.Issue(ctx, authCfg)
		if err != nil {
			return engine.Credentials{}, fmt.Errorf("%w: %w", ErrAuthFailed, err)
		}

		return engine.Credentials{URL: creds.URL, Token: creds.Token, Extra: creds.Extra}, nil
	}

	creds, err := issue(ctx)
	if err != nil {
		return "", engine.Credentials{}, nil, err
	}

	return provider.Engine(), creds, issue, nil
}
