package mtslink

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"net/http"
	"net/url"

	"github.com/crossloom/crossloom/transport/rtc/internal/auth"
	"github.com/crossloom/crossloom/transport/rtc/internal/protect"
	"github.com/crossloom/crossloom/transport/rtc/internal/roomhint"
)

// what a guest is called when the caller names none; the service refuses an
// empty one (400 ERROR_BAD_REQUEST)
const defaultNickname = "Гость"

// produces mtslink engine credentials for the MTS Link service
type Provider struct {
	gateway string
}

// returns an MTS Link auth provider against the production gateway
func New() Provider { return Provider{} }

// reports which engine consumes credentials from this auth provider
func (Provider) Engine() string { return "mtslink" }

func (Provider) DefaultServiceURL() string { return webOrigin }

func (Provider) newClient(cfg auth.Config) *http.Client {
	resolver := cfg.Resolver
	if resolver == nil {
		resolver = protect.NewResolver(cfg.DNSServer)
	}
	return protect.NewHTTPClient(resolver)
}

// walks a guest into the room and returns what the mtslink engine joins with
func (p Provider) Issue(ctx context.Context, cfg auth.Config) (auth.Credentials, error) {
	room, ice := roomhint.Split(cfg.RoomURL)
	if ice == roomhint.ICEDefault {
		ice = roomhint.Mode(cfg.DefaultICE)
	}
	event, session, err := parseEventLink(room)
	if err != nil {
		return auth.Credentials{}, err
	}
	gateway := p.gateway
	if gateway == "" {
		gateway = defaultGateway
	}
	client := p.newClient(cfg)
	defer client.CloseIdleConnections()

	if session == "" {
		if session, err = eventSession(ctx, client, gateway, event); err != nil {
			return auth.Credentials{}, err
		}
	}
	nickname := cfg.Name
	if nickname == "" {
		nickname = defaultNickname
	}
	g, err := guestLogin(ctx, client, gateway, session, nickname)
	if err != nil {
		return auth.Credentials{}, err
	}
	server, err := mediaServer(ctx, client, gateway, session, g)
	if err != nil {
		return auth.Credentials{}, err
	}
	conf, err := newConference(ctx, client, gateway, session, g)
	if err != nil {
		return auth.Credentials{}, err
	}
	token, err := joinToken(ctx, client, gateway, session, g)
	if err != nil {
		// the conference is made and nothing will join it: take it back rather
		// than leave it in the room's list for good
		_ = leave(ctx, client, gateway, conf.id, g.cookies)
		return auth.Credentials{}, err
	}

	extra := map[string]string{
		"gateway": gateway, "sessionId": session, "userId": g.userID, "conferenceId": conf.id,
	}
	if ice != roomhint.ICEDefault {
		extra["ice"] = ice
	}
	return auth.Credentials{
		URL:   roomJoinURL(server, session, g.userID, nickname, token, conf.publishToken),
		Token: g.cookies,
		Extra: extra,
	}, nil
}

// the SFU join the web client issues for a meeting, as far as it names the
// guest (measured 2026-10-11)
func roomJoinURL(server, session, userID, nickname, joinToken, publishToken string) string {
	var raw [8]byte
	_, _ = rand.Read(raw[:])
	did := hex.EncodeToString(raw[:])
	q := url.Values{}
	q.Set("userId", userID)
	q.Set("joinToken", joinToken)
	q.Set("disableRecording", yes)
	q.Set("userName", nickname)
	q.Set("publishToken", publishToken)
	q.Set("did", did)
	q.Set("pid", did[1:]+did[:1])
	return "https://" + server + "/rtc/room/" + session + "/join?" + q.Encode()
}
