package bitrix24

import (
	"errors"
	"net/url"
	"regexp"
	"strings"

	"github.com/crossloom/crossloom/transport/rtc/internal/auth"
)

var ErrInvalidRoom = errors.New("bitrix24: room id is not <portal>/<alias>")

const zones = `(?:ru|by|kz|com|de|eu|es|fr|it|pl|uk|in|com\.br|com\.tr)`

var (
	portalRE = regexp.MustCompile(`^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?\.bitrix24\.` + zones + `$`)
	aliasRE  = regexp.MustCompile(`^[A-Za-z0-9]{4,32}$`)
)

// one conference: the portal's host and the conference alias
type Room struct{ Portal, Alias string }

func (r Room) ID() string { return r.Portal + "/" + r.Alias }

func (r Room) Origin() string { return "https://" + r.Portal }

// reads [https://]<portal>/[video/]<alias>; the query and the fragment are
// dropped
func ParseRoom(raw string) (Room, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return Room{}, auth.ErrRoomIDRequired
	}
	// a scheme is what precedes "://" with no '/', '?' or '#' before it: a URL
	// in the query or the fragment is part of the dropped tail
	if i := strings.Index(raw, "://"); i >= 0 && !strings.ContainsAny(raw[:i], "/?#") {
		if !strings.EqualFold(raw[:i], "https") {
			return Room{}, ErrInvalidRoom
		}
		raw = raw[i+3:]
	}
	u, err := url.Parse("https://" + raw)
	if err != nil || u.User != nil || u.Host != u.Hostname() {
		return Room{}, ErrInvalidRoom
	}
	portal := strings.ToLower(u.Hostname())
	path, ok := strings.CutPrefix(strings.TrimSuffix(u.EscapedPath(), "/"), "/")
	alias := strings.TrimPrefix(path, "video/")
	if !ok || !portalRE.MatchString(portal) || !aliasRE.MatchString(alias) {
		return Room{}, ErrInvalidRoom
	}
	return Room{Portal: portal, Alias: alias}, nil
}
