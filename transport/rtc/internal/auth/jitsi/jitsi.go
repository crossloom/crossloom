// package jitsi implements a pass-through auth provider for self-hosted Jitsi
// Meet instances
package jitsi

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/crossloom/crossloom/transport/rtc/internal/auth"
)

// the auth.Credentials.Extra key that carries the Jitsi room name (the
// conference identifier on the host)
const CredentialKeyRoom = "room"

var ErrInvalidRoomURL = errors.New("jitsi: invalid room URL (expected host/room or https://host/room)")

// produces engine credentials for a Jitsi Meet room
type Provider struct{}

// reports which engine consumes credentials from this auth provider
func (Provider) Engine() string { return "jitsi" }

const defaultServiceURL = "https://meet.handyweb.org"

// returns the default Jitsi Meet service URL used by config defaults and
// interactive helpers
func (Provider) DefaultServiceURL() string { return defaultServiceURL }

// parses cfg.RoomURL into host+room and returns engine credentials
func (Provider) Issue(_ context.Context, cfg auth.Config) (auth.Credentials, error) {
	host, room, err := parseRoomURL(cfg.RoomURL)
	if err != nil {
		return auth.Credentials{}, err
	}
	return auth.Credentials{
		URL:   host,
		Token: "",
		Extra: map[string]string{CredentialKeyRoom: room},
	}, nil
}

// splits a Jitsi room URL into (host, room)
func parseRoomURL(raw string) (string, string, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return "", "", auth.ErrRoomIDRequired
	}
	if idx := strings.Index(raw, "://"); idx >= 0 {
		raw = raw[idx+3:]
	}
	raw = strings.TrimPrefix(raw, "//")
	raw = strings.TrimPrefix(raw, "/")
	slash := strings.Index(raw, "/")
	if slash <= 0 {
		return "", "", fmt.Errorf("%w: %q", ErrInvalidRoomURL, raw)
	}
	host := strings.TrimSpace(raw[:slash])
	room := strings.Trim(raw[slash+1:], "/")
	if host == "" || room == "" {
		return "", "", fmt.Errorf("%w: %q", ErrInvalidRoomURL, raw)
	}
	return host, room, nil
}
