package bitrix24

import "net/http"

const (
	// the browser every call says it is
	UserAgent = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 " +
		"(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
	// goes with it
	AcceptLanguage = "en-US,en;q=0.9"
)

// sets the one browser identity of every request. origin is the page's origin;
// form is true for a form post
func BrowserHeaders(h http.Header, origin string, form bool) {
	h.Set("User-Agent", UserAgent)
	h.Set("Accept", "application/json, text/plain, */*")
	h.Set("Accept-Language", AcceptLanguage)
	h.Set("Origin", origin)
	h.Set("Referer", origin+"/")
	h.Set("Sec-Fetch-Dest", "empty")
	h.Set("Sec-Fetch-Mode", "cors")
	h.Set("Sec-Fetch-Site", "same-origin")
	if form {
		h.Set("Content-Type", "application/x-www-form-urlencoded")
	}
}
