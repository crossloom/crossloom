package jitsi

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/crossloom/crossloom/transport/rtc/internal/j"

	"github.com/crossloom/crossloom/transport/rtc/internal/logger"
)

// Jitsi config.js discovery

const (
	configJSPath     = "/config.js"
	configJSAttempts = 3
	// all of config.js the library looks at: it reads the answer with one Read
	// into a 64 KiB buffer
	configJSMaxBody = 64 << 10

	// the pause before the second attempt; the third waits twice as long
	configJSBackoff = time.Second
	// bounds one attempt, from the request to the end of the body
	configJSAttemptTimeout = 5 * time.Second
	// how long the rest of the body gets once the lines read declare the domain
	configJSGrace = time.Second
	// bounds discovery, attempts and pauses together
	configJSBudget = 10 * time.Second

	fallbackXMPPDomain = "meet.jitsi"
	fallbackMUCDomain  = "muc." + fallbackXMPPDomain
	// what a docker-jitsi-meet config.js says about its XMPP hosts, in the
	// shape it says it
	fallbackConfig = "var config = {};\n" +
		"config.hosts = {};\n" +
		"config.hosts.domain = '" + fallbackXMPPDomain + "';\n" +
		"config.hosts.muc = '" + fallbackMUCDomain + "';\n"

	// the one the library's websocket dial sends
	browserUserAgent = "Mozilla/5.0 (X11; Linux x86_64; rv:150.0) Gecko/20100101 Firefox/150.0"
)

var errNoHostsDomain = errors.New("no hosts.domain")

// a config.js answer other than 200: "HTTP 403 text/html"
type statusError struct {
	code      int
	mediaType string
}

func (e *statusError) Error() string {
	return fmt.Sprintf("HTTP %d %s", e.code, e.mediaType)
}

// reports an answer the same request gets again, so that another attempt only
// waits for it
func (e *statusError) final() bool {
	redirect := e.code >= http.StatusMultipleChoices && e.code < http.StatusBadRequest
	return redirect || e.code == http.StatusNotFound || e.code == http.StatusGone
}

type configJSLimits struct {
	pause   time.Duration // before the second attempt, twice that before the third
	attempt time.Duration // one attempt, request to end of body
	grace   time.Duration // the rest of the body once the domain is in
	budget  time.Duration // attempts and pauses together
}

type configJS struct {
	base     http.RoundTripper
	fallback bool // answer config.js with fallbackConfig, offline
	// when set, is a signalling WebSocket URL the credentials carry: config.js
	// is answered with signalConfig, offline
	signal string
	limits configJSLimits

	mu     sync.Mutex
	found  string // the domain the library takes from the config.js it was handed
	reason string // why discovery failed, "" when it did not
}

func newConfigJS(base http.RoundTripper, fallback bool, limits configJSLimits) *configJS {
	if base == nil {
		base = http.DefaultTransport
	}
	c := &configJS{base: base, fallback: fallback, limits: limits}
	if c.limits.pause <= 0 {
		c.limits.pause = configJSBackoff
	}
	if c.limits.attempt <= 0 {
		c.limits.attempt = configJSAttemptTimeout
	}
	if c.limits.grace <= 0 {
		c.limits.grace = configJSGrace
	}
	if c.limits.budget <= 0 {
		c.limits.budget = configJSBudget
	}
	return c
}

func (c *configJS) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.Method != http.MethodGet || req.URL.Path != configJSPath {
		return c.base.RoundTrip(req)
	}
	if c.signal != "" {
		if req.Body != nil {
			_ = req.Body.Close()
		}
		c.mu.Lock()
		c.found, c.reason = fallbackXMPPDomain, ""
		c.mu.Unlock()
		return configResponse(req, signalConfig(c.signal)), nil
	}
	if c.fallback {
		if req.Body != nil {
			_ = req.Body.Close()
		}
		return fallbackResponse(req), nil
	}
	resp, domain, err := c.fetch(req)
	c.mu.Lock()
	c.found, c.reason = domain, ""
	if err != nil {
		c.reason = err.Error()
	}
	c.mu.Unlock()
	return resp, err
}

// the domain the library takes from the config.js it was handed
func (c *configJS) domain() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.found
}

// why discovery failed, "" when it did not or never ran
func (c *configJS) failure() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.reason
}

// tries config.js up to configJSAttempts times within the budget, one and then
// two pauses apart
func (c *configJS) fetch(req *http.Request) (*http.Response, string, error) {
	ctx, cancel := context.WithTimeout(req.Context(), c.limits.budget)
	defer cancel()
	for attempt := 1; ; attempt++ {
		resp, domain, err := c.try(ctx, req)
		if err == nil {
			return resp, domain, nil
		}
		logger.Debugf("jitsi: config.js attempt %d/%d: %v", attempt, configJSAttempts, err)
		var status *statusError
		if attempt == configJSAttempts || ctx.Err() != nil || (errors.As(err, &status) && status.final()) {
			return nil, "", err
		}
		if waitErr := sleepContext(ctx, time.Duration(attempt)*c.limits.pause); waitErr != nil {
			return nil, "", fmt.Errorf("%w, after %w", waitErr, err)
		}
	}
}

func (c *configJS) try(ctx context.Context, req *http.Request) (*http.Response, string, error) {
	attemptCtx, cancel := context.WithTimeout(ctx, c.limits.attempt)
	defer cancel()
	resp, err := c.base.RoundTrip(browserRequest(attemptCtx, req))
	if err != nil {
		return nil, "", fmt.Errorf("get config.js: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		_ = resp.Body.Close()
		return nil, "", &statusError{code: resp.StatusCode, mediaType: mediaType(resp.Header)}
	}
	body, err := readConfig(resp.Body, c.limits.grace, cancel)
	_ = resp.Body.Close()
	read := len(body)
	if err != nil || read == configJSMaxBody {
		body = wholeLines(body)
	}
	domain := libraryDomain(body)
	switch {
	case domain == "" && err != nil:
		return nil, "", err
	case domain == "":
		return nil, "", fmt.Errorf("%w in %d bytes of %s", errNoHostsDomain, read, mediaType(resp.Header))
	case err != nil:
		logger.Debugf("jitsi: config.js cut after %d bytes (%v); its domain came before", read, err)
	}
	resp.Body = io.NopCloser(bytes.NewReader(body))
	resp.ContentLength = int64(len(body))
	resp.Request = req
	return resp, domain, nil
}

// reads body up to configJSMaxBody, until it ends, fails or fills the window
func readConfig(body io.Reader, grace time.Duration, stop func()) ([]byte, error) {
	buf := make([]byte, 0, configJSMaxBody)
	scanned := 0 // whole lines already searched for the domain
	var timer *time.Timer
	defer func() {
		if timer != nil {
			timer.Stop()
		}
	}()
	for len(buf) < cap(buf) {
		n, err := body.Read(buf[len(buf):cap(buf)])
		buf = buf[:len(buf)+n]
		if errors.Is(err, io.EOF) {
			return buf, nil
		}
		if err != nil {
			return buf, fmt.Errorf("read config.js: %w", err)
		}
		if timer == nil {
			whole := len(wholeLines(buf))
			if libraryDomain(buf[scanned:whole]) != "" {
				timer = time.AfterFunc(grace, stop)
			}
			scanned = whole
		}
	}
	return buf, nil
}

func wholeLines(b []byte) []byte {
	return b[:bytes.LastIndexByte(b, '\n')+1]
}

// a copy of req under ctx, with the headers a browser sends for the script
// where req has none of its own
func browserRequest(ctx context.Context, req *http.Request) *http.Request {
	r := req.Clone(ctx)
	if r.Header == nil {
		r.Header = make(http.Header)
	}
	for _, h := range [...][2]string{
		{"User-Agent", browserUserAgent},
		{"Accept", "*/*"},
		{"Accept-Language", "en-US,en;q=0.9"},
		{"Referer", req.URL.Scheme + "://" + req.URL.Host + "/"},
	} {
		if r.Header.Get(h[0]) == "" {
			r.Header.Set(h[0], h[1])
		}
	}
	return r
}

// the Content-Type of an answer without its parameters
func mediaType(h http.Header) string {
	mt, _, _ := strings.Cut(h.Get("Content-Type"), ";")
	if mt = strings.TrimSpace(mt); mt != "" {
		return mt
	}
	return "no content-type"
}

// the config.js of a service that has none and hands out its signalling URL
// with the credentials (Kontur Talk)
func signalConfig(signal string) string {
	return fallbackConfig + "config.websocket = '" + signal + "';\n"
}

func fallbackResponse(req *http.Request) *http.Response {
	return configResponse(req, fallbackConfig)
}

func configResponse(req *http.Request, body string) *http.Response {
	return &http.Response{
		Status:        "200 OK",
		StatusCode:    http.StatusOK,
		Proto:         "HTTP/1.1",
		ProtoMajor:    1,
		ProtoMinor:    1,
		Header:        http.Header{"Content-Type": {"application/javascript"}},
		Body:          io.NopCloser(strings.NewReader(body)),
		ContentLength: int64(len(body)),
		Request:       req,
	}
}

func sleepContext(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("wait for config.js retry: %w", ctx.Err())
	}
}

// the XMPP domain the j library takes from a config.js body, by its own rules
// (extractStringField in its internal/xmpp)
func libraryDomain(body []byte) string {
	for line := range bytes.Lines(body) {
		t := bytes.TrimSpace(line)
		t = bytes.TrimPrefix(t, []byte("config.hosts."))
		t = bytes.TrimPrefix(t, []byte("config."))
		rest, ok := bytes.CutPrefix(t, []byte("domain"))
		if !ok || len(rest) == 0 || strings.IndexByte(":= \t", rest[0]) < 0 {
			continue
		}
		expr := bytes.TrimLeft(rest, " \t:=")
		if i := bytes.IndexAny(expr, ";,"); i >= 0 {
			expr = expr[:i]
		}
		if i := commentStart(expr); i >= 0 {
			expr = expr[:i]
		}
		if v := joinLiterals(expr); v != "" {
			return v
		}
	}
	return ""
}

// where a // comment starts in expr outside string literals, or -1
func commentStart(expr []byte) int {
	var quote byte
	for i, ch := range expr {
		switch {
		case quote != 0:
			if ch == quote {
				quote = 0
			}
		case ch == '\'' || ch == '"':
			quote = ch
		case ch == '/' && i+1 < len(expr) && expr[i+1] == '/':
			return i
		}
	}
	return -1
}

// the string literals of a JS expression, joined, up to one left open
func joinLiterals(expr []byte) string {
	var out []byte
	for {
		start := bytes.IndexAny(expr, `'"`)
		if start < 0 {
			return string(out)
		}
		end := bytes.IndexByte(expr[start+1:], expr[start])
		if end < 0 {
			return string(out)
		}
		out = append(out, expr[start+1:start+1+end]...)
		expr = expr[start+2+end:]
	}
}

// reports whether a failed join gets one more try on the docker-jitsi-meet
// defaults
func shouldRetryWithFallback(joinErr error, discoveryFailed bool) bool {
	return joinErr != nil && discoveryFailed && strings.Contains(joinErr.Error(), "<host-unknown")
}

// joins the room with config.js discovery under the library
func (s *Session) joinMUC(ctx context.Context) (*j.Session, error) {
	cfg, disc := s.joinConfig(false)
	host := cfg.Host
	if disc.signal != "" {
		host = theSpace
	}
	jSess, err := j.JoinMUC(ctx, cfg)
	failure := disc.failure()
	fallback := shouldRetryWithFallback(err, failure != "")
	if fallback {
		logger.Infof("jitsi: server refused XMPP domain %s, config.js unavailable (%s); retrying with %s",
			host, failure, fallbackXMPPDomain)
		cfg, _ = s.joinConfig(true)
		jSess, err = j.JoinMUC(ctx, cfg)
	}
	if err != nil {
		if failure != "" {
			return nil, s.withhold(fmt.Errorf("jitsi join muc: %w (config.js unavailable: %s)", err, failure))
		}
		return nil, s.withhold(fmt.Errorf("jitsi join muc: %w", err))
	}
	switch domain := disc.domain(); {
	case fallback:
		logger.Infof("jitsi: XMPP domain %s (docker-jitsi-meet default)", fallbackXMPPDomain)
	case domain != "":
		logger.Infof("jitsi: XMPP domain %s (from config.js)", domain)
	default:
		logger.Infof("jitsi: XMPP domain %s (web host; config.js unavailable: %s)", host, failure)
	}
	return jSess, nil
}

// the library's config for one join: a copy of the session's http.Client with a
// configJS under it
func (s *Session) joinConfig(fallback bool) (j.Config, *configJS) {
	client := &http.Client{}
	if s.httpClient != nil {
		*client = *s.httpClient
	}
	disc := newConfigJS(client.Transport, fallback, s.configJSLimits)
	host, room, signal := s.target()
	disc.signal = signal
	client.Transport = disc
	return j.Config{
		Host:       host,
		Room:       room,
		Nick:       s.name,
		HTTPClient: client,
		Dialer:     s.dialer,
	}, disc
}
