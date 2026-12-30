package h2

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
)

// Message is a request as the settings have it. path and headers may have
// {names} in them
type Message struct {
	Method string `json:"method"`
	// added to the path of the url
	Path    string            `json:"path"`
	Headers map[string]string `json:"headers"`
	// what the server answers with
	ResponseHeaders map[string]string `json:"response_headers"`

	path, query []template
	headers     map[string]template
	response    map[string]template
}

const (
	varSession = "session"
	varSeq     = "seq"
	varOffset  = "offset"
	varData    = "data"
	varRandom  = "random"
)

var patterns = map[string]string{
	varSession: `[A-Za-z0-9_-]{22}`,
	varSeq:     `[0-9]{1,19}`,
	varOffset:  `[0-9]{1,19}`,
	varData:    `[A-Za-z0-9_-]+`,
	varRandom:  `[A-Za-z0-9]*`,
}

// text with {names}
type template struct {
	key   string // of a query
	parts []part
	match *regexp.Regexp
}

type part struct {
	text, name string
	min, max   int // length of a random one
}

var placeholder = regexp.MustCompile(`\{([a-z]+)(?::(\d+)-(\d+))?\}`)

func parseTemplate(s string, allowed []string) (t template, err error) {
	re, rest := "^", 0
	literal := func(text string) error {
		if strings.ContainsAny(text, "{}") {
			return fmt.Errorf("unknown {} in %q", s)
		}
		t.parts = append(t.parts, part{text: text})
		re += regexp.QuoteMeta(text)
		return nil
	}
	for _, m := range placeholder.FindAllStringSubmatchIndex(s, -1) {
		if err := literal(s[rest:m[0]]); err != nil {
			return t, err
		}
		rest = m[1]
		p := part{name: s[m[2]:m[3]]}
		if p.name == varRandom {
			if m[4] < 0 {
				return t, fmt.Errorf("{random} needs a length, like {random:16-32}, in %q", s)
			}
			p.min, _ = strconv.Atoi(s[m[4]:m[5]])
			p.max, _ = strconv.Atoi(s[m[6]:m[7]])
			if p.max < p.min || p.max > 1<<16 {
				return t, fmt.Errorf("length of {random} in %q", s)
			}
		} else if m[4] >= 0 || !slices.Contains(allowed, p.name) {
			return t, fmt.Errorf("%s cannot be in %q", s[m[0]:m[1]], s)
		}
		t.parts = append(t.parts, p)
		re += "(" + patterns[p.name] + ")"
	}
	if err := literal(s[rest:]); err != nil {
		return t, err
	}
	t.match, err = regexp.Compile(re + "$")
	return t, err
}

const letters = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789"

func (t *template) render(vars map[string]string) string {
	var b strings.Builder
	for _, p := range t.parts {
		switch p.name {
		case "":
			b.WriteString(p.text)
		case varRandom:
			for range p.min + rand.IntN(p.max-p.min+1) {
				b.WriteByte(letters[rand.IntN(len(letters))])
			}
		default:
			b.WriteString(vars[p.name])
		}
	}
	return b.String()
}

// whether the server needs to look at it
func (t *template) reads() bool {
	for _, p := range t.parts {
		if p.name != "" && p.name != varRandom {
			return true
		}
	}
	return false
}

func (t *template) read(s string, vars map[string]string) bool {
	m := t.match.FindStringSubmatch(s)
	if m == nil {
		return false
	}
	i := 0
	for _, p := range t.parts {
		if p.name != "" {
			i++
			vars[p.name] = m[i]
		}
	}
	return true
}

func (m *Message) compile(allowed ...string) error {
	if !regexp.MustCompile(`^[A-Z]+$`).MatchString(m.Method) || m.Method == "CONNECT" {
		return errors.New("method is required, like GET or POST")
	}
	path, query, _ := strings.Cut(m.Path, "?")
	if strings.ContainsAny(m.Path, "# ") {
		return fmt.Errorf("path %q", m.Path)
	}
	t, err := parseTemplate(path, allowed)
	if err != nil {
		return fmt.Errorf("path: %w", err)
	}
	m.path = []template{t}
	if query != "" {
		for kv := range strings.SplitSeq(query, "&") {
			k, v, _ := strings.Cut(kv, "=")
			t, err := parseTemplate(v, allowed)
			if err != nil {
				return fmt.Errorf("path: %w", err)
			}
			t.key = k
			m.query = append(m.query, t)
		}
	}
	if m.headers, err = headers(m.Headers, allowed); err != nil {
		return fmt.Errorf("headers: %w", err)
	}
	if m.response, err = headers(m.ResponseHeaders, nil); err != nil {
		return fmt.Errorf("response_headers: %w", err)
	}
	return nil
}

func headers(in map[string]string, allowed []string) (map[string]template, error) {
	out := map[string]template{}
	for name, value := range in {
		l := strings.ToLower(name)
		if !regexp.MustCompile(`^[a-z0-9_-]+$`).MatchString(l) || strings.ContainsAny(value, "\r\n\x00") {
			return nil, fmt.Errorf("invalid header %q", name)
		}
		switch l {
		case "host", "connection", "content-length", "transfer-encoding", "upgrade", "keep-alive":
			return nil, fmt.Errorf("%s is set by crossloom", l)
		}
		t, err := parseTemplate(value, allowed)
		if err != nil {
			return nil, err
		}
		if _, ok := out[l]; ok {
			return nil, fmt.Errorf("%s is there twice", l)
		}
		out[l] = t
	}
	return out, nil
}

// how often a name is used
func (m *Message) uses(name string) (n int) {
	count := func(t template) {
		for _, p := range t.parts {
			if p.name == name {
				n++
			}
		}
	}
	for _, t := range append(m.path, m.query...) {
		count(t)
	}
	for _, t := range m.headers {
		count(t)
	}
	return n
}

func (m *Message) request(base string, vars map[string]string, length int64) *Request {
	r := &Request{Method: m.Method, Path: base + m.path[0].render(vars), Header: map[string]string{}, Length: length}
	sep := "?"
	for _, t := range m.query {
		r.Path += sep + t.key + "=" + t.render(vars)
		sep = "&"
	}
	for name, t := range m.headers {
		r.Header[name] = t.render(vars)
	}
	return r
}

// read tells whether r is such a request, and what its names stand for. only
// what has names in it is compared: a cdn may change the rest
func (m *Message) read(base string, r *http.Request) (map[string]string, bool) {
	path, ok := strings.CutPrefix(r.URL.Path, base)
	vars := map[string]string{}
	if !ok || r.Method != m.Method || !m.path[0].read(path, vars) {
		return nil, false
	}
	var query url.Values
	for _, t := range m.query {
		if !t.reads() {
			continue
		}
		if query == nil {
			query = r.URL.Query()
		}
		if !t.read(query.Get(t.key), vars) {
			return nil, false
		}
	}
	for name, t := range m.headers {
		if t.reads() && !t.read(r.Header.Get(name), vars) {
			return nil, false
		}
	}
	return vars, true
}

func (m *Message) respond(h http.Header) {
	h.Set("Content-Type", "application/octet-stream")
	h.Set("Cache-Control", "no-store, no-transform")
	for name, t := range m.response {
		if v := t.render(nil); v != "" {
			h.Set(name, v)
		} else {
			h.Del(name)
		}
	}
}
