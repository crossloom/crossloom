// package salutejazz is the auth provider for the SaluteJazz (Sber) video
// service
package salutejazz

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"regexp"
	"strings"

	"github.com/crossloom/crossloom/transport/rtc/internal/auth"
)

const (
	defaultAPIBase = "https://bk.salutejazz.ru"
	// the fallback join endpoint used only if a preconnect response ever omits
	// connectorUrl
	defaultConnectorURL = "wss://ws.salutejazz.ru/connector"

	originHeader = "https://salutejazz.ru"
	userAgent    = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/145.0.0.0 Safari/537.36"
)

var (
	errPreconnect = errors.New("preconnect failed")
)

// matches one half (code or password) of a "<code>:<password>" room reference:
// lowercase alphanumeric
var roomPartRE = regexp.MustCompile(`^[a-z0-9]{4,16}$`)

// the subset of the SaluteJazz /preconnect response this provider needs
type preconnectReply struct {
	ConnectorURL string `json:"connectorUrl"`
}

// splits a "<code>:<password>" room reference at the first colon
func splitRoomRef(ref string) (string, string, error) {
	// never interpolate ref (or either half of it) into the returned error
	i := strings.IndexByte(ref, ':')
	if i < 0 {
		return "", "", fmt.Errorf("%w: expected \"<code>:<password>\"", auth.ErrRoomIDRequired)
	}
	code, password := ref[:i], ref[i+1:]
	if !roomPartRE.MatchString(code) || !roomPartRE.MatchString(password) {
		return "", "", fmt.Errorf("%w: malformed room reference", auth.ErrRoomIDRequired)
	}
	return code, password, nil
}

func (p Provider) apiURL() string {
	if p.apiBase == "" {
		return defaultAPIBase
	}
	return p.apiBase
}

// calls POST /room/<code>/preconnect - the call the official client makes
// before every join
func (p Provider) preconnect(ctx context.Context, client *http.Client, code, password string) (string, error) {
	reqBody, err := json.Marshal(map[string]any{
		"password": password,
		// mirrors the feature-flag object the web client sends alongside the
		// password
		"jazzNextMigration": map[string]any{
			"b2bBaseRoomSupport":               true,
			"demoRoomBaseSupport":              true,
			"demoRoomVersionSupport":           2,
			"mediaWithoutAutoSubscribeSupport": true,
			"webinarSpeakerSupport":            true,
			"webinarViewerSupport":             true,
			"sdkRoomSupport":                   true,
			"sberclassRoomSupport":             true,
		},
	})
	if err != nil {
		return "", fmt.Errorf("marshal preconnect body: %w", err)
	}

	u := p.apiURL() + "/room/" + code + "/preconnect"
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, u, bytes.NewReader(reqBody))
	if err != nil {
		return "", fmt.Errorf("create request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Origin", originHeader)
	req.Header.Set("User-Agent", userAgent)

	res, err := auth.DoJSON[preconnectReply](client, req, errPreconnect)
	if err != nil {
		return "", fmt.Errorf("preconnect: %w", err)
	}
	return res.ConnectorURL, nil
}
