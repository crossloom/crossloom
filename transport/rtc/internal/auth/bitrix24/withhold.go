package bitrix24

import (
	"cmp"
	"net/url"
	"regexp"
	"slices"
	"strings"
)

const (
	withheldMark = "<withheld>"
	addrMark     = "<addr>"
)

// run in this order: the join data before the JWT shape it may have, IPv6
// before the IPv4 tail it may hold
var masks = []struct {
	re   *regexp.Regexp
	with string
}{
	{regexp.MustCompile(`roomData=[^&\s"'<>]+`), "roomData=" + withheldMark},
	{regexp.MustCompile(`"roomData"\s*:\s*"[^"]*"`), `"roomData":"` + withheldMark + `"`},
	{regexp.MustCompile(`eyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+`), "<token>"},
	{regexp.MustCompile(`(?i)[a-z0-9-]+\.bitrix24\.(com\.br|com\.tr|ru|by|kz|com|de|eu|es|fr|it|pl|uk|in)\b`), "<portal>"},
	{regexp.MustCompile(`(?i)(^|[^.0-9a-f])(?:[0-9a-f]{0,4}:){2,}(?:(?:\d{1,3}\.){3}\d{1,3}|[0-9a-f]{0,4})`),
		"${1}" + addrMark},
	{regexp.MustCompile(`\b(?:\d{1,3}\.){3}\d{1,3}\b`), addrMark},
}

// takes the secrets, in plain and query-escaped form
func MaskText(s string, secrets ...string) string {
	var forms []string
	for _, secret := range secrets {
		if secret != "" {
			forms = append(forms, secret, url.QueryEscape(secret))
		}
	}
	// the longest first, so a portal goes whole before its label
	slices.SortStableFunc(forms, func(a, b string) int { return cmp.Compare(len(b), len(a)) })
	pairs := make([]string, 0, 2*len(forms))
	for _, form := range forms {
		pairs = append(pairs, form, withheldMark)
	}
	s = strings.NewReplacer(pairs...).Replace(s)
	for _, m := range masks {
		s = m.re.ReplaceAllString(s, m.with)
	}
	return s
}

// an error whose text is masked and whose chain is the original's
type withheld struct {
	msg string
	err error
}

func (w *withheld) Error() string { return w.msg }
func (w *withheld) Unwrap() error { return w.err }

// masks err's text with MaskText and keeps its chain
func Withhold(err error, secrets ...string) error {
	if err == nil {
		return nil
	}
	return &withheld{msg: MaskText(err.Error(), secrets...), err: err}
}
