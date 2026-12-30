// portions adapted from kulikov0/whitelist-bypass (MIT), relay/dion

package dion

import (
	"net/http"

	"github.com/crossloom/crossloom/transport/rtc/internal/uuid"
)

// the web client's identity, as measured live: every DION call and the
// WebSocket dial carry it
const (
	webOrigin = "https://dion.vc"
	apiBase   = "https://api.dion.vc"

	userAgent = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 " +
		"(KHTML, like Gecko) Chrome/147.0.0.0 Safari/537.36"
)

var identity = [][2]string{
	{"User-Agent", userAgent},
	{"Accept", "*/*"},
	{"Accept-Language", "en"},
	{"Origin", webOrigin},
	{"Referer", webOrigin + "/"},
	{"Sec-Fetch-Dest", "empty"},
	{"Sec-Fetch-Mode", "cors"},
	{"Sec-Fetch-Site", "same-site"},
	{"d-platform", "web"},
	{"d-browser-type", "Chrome"},
	{"d-browser-version", "147.0.0.0"},
	{"d-device-type", "pc"},
	{"d-device-brand", "Dell"},
	{"d-device-model", "PC"},
	{"d-os", "Windows"},
	{"d-os-version", "10"},
	{"d-screen-width", "1920"},
	{"d-screen-height", "1080"},
}

// sets the Chrome identity and a fresh X-Request-ID on h
func Headers(h http.Header) {
	for _, kv := range identity {
		h.Set(kv[0], kv[1])
	}
	h.Set("X-Request-ID", RequestID())
}

func RequestID() string { return uuid.New() }
