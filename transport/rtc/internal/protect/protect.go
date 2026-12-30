// package protect provides functions to protect sockets from VPN routing
package protect

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"regexp"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/crossloom/crossloom/transport/rtc/internal/ws"
)

const (
	defaultDialTimeout       = 10 * time.Second
	defaultKeepAlive         = 30 * time.Second
	defaultIdleConnTimeout   = 30 * time.Second
	defaultTLSHandshake      = 10 * time.Second
	defaultResponseHeader    = 10 * time.Second
	defaultWebSocketTimeout  = 10 * time.Second
	defaultHTTPClientTimeout = 30 * time.Second
	defaultStatusBodyLimit   = 1024
)

var (
	errRequestBodyNotReplayable = errors.New("request body is not replayable")
	sensitiveFieldRE            = regexp.MustCompile(
		`(?i)((?:access[_-]?token|room[_-]?token|token|credentials)"?\s*[:=]\s*"?)` +
			`[^",\s}]+`,
	)
	sensitiveBearerRE = regexp.MustCompile(`(?i)(bearer\s+)[A-Za-z0-9._~+/=-]+`)
)

var ErrProtectorRejected = errors.New("socket protector rejected the socket")

type protectorHolder struct {
	protect func(int) bool
}

var protector atomic.Pointer[protectorHolder]

func HasProtector() bool {
	return protector.Load() != nil
}

func controlFunc(network, _ string, c syscall.RawConn) error {
	current := protector.Load()
	if current == nil {
		return nil
	}
	var err error
	controlErr := c.Control(func(fd uintptr) {
		if !current.protect(int(fd)) {
			err = &net.OpError{Op: "protect", Net: network, Err: ErrProtectorRejected}
		}
	})
	if controlErr != nil {
		return fmt.Errorf("control failed: %w", controlErr)
	}
	return err
}

// returns the shared TLS policy for provider HTTP/WebSocket clients
func newTLSConfig() *tls.Config {
	return &tls.Config{MinVersion: tls.VersionTLS12}
}

// returns an HTTP transport using protected sockets and sane timeouts
func newHTTPTransport(lookups ...Lookup) *http.Transport {
	return &http.Transport{
		Proxy:                 http.ProxyFromEnvironment,
		DialContext:           NewDialer(lookups...).DialContext,
		TLSClientConfig:       newTLSConfig(),
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          10,
		IdleConnTimeout:       defaultIdleConnTimeout,
		TLSHandshakeTimeout:   defaultTLSHandshake,
		ResponseHeaderTimeout: defaultResponseHeader,
	}
}

// returns an http.Client using protected sockets with DNS retry
func NewHTTPClient(lookups ...Lookup) *http.Client {
	return &http.Client{
		Transport: &retryTransport{base: newHTTPTransport(lookups...)},
		Timeout:   defaultHTTPClientTimeout,
	}
}

type retryTransport struct {
	base http.RoundTripper
}

func (t *retryTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	const maxRetries = 3
	var resp *http.Response
	var err error
	for i := range maxRetries {
		if waitErr := waitForRetry(req.Context(), i); waitErr != nil {
			return nil, waitErr
		}
		attempt, requestErr := requestForAttempt(req, i)
		if requestErr != nil {
			// a body that cannot be replayed is a reason not to retry, not a
			// failure of its own
			if err != nil {
				return resp, fmt.Errorf("round trip: %w", err)
			}
			return resp, fmt.Errorf("prepare retry: %w", requestErr)
		}
		resp, err = t.base.RoundTrip(attempt)
		if err == nil || !isRetriableError(err) {
			if err != nil {
				return resp, fmt.Errorf("round trip: %w", err)
			}
			return resp, nil
		}
		if resp != nil && resp.Body != nil {
			_ = resp.Body.Close()
		}
	}
	return resp, fmt.Errorf("round trip after %d retries: %w", maxRetries, err)
}

func waitForRetry(ctx context.Context, attempt int) error {
	if attempt == 0 {
		return nil
	}
	timer := time.NewTimer(time.Duration(attempt) * 500 * time.Millisecond)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("retry wait: %w", ctx.Err())
	}
}

func requestForAttempt(req *http.Request, attempt int) (*http.Request, error) {
	if attempt == 0 {
		return req, nil
	}
	retry := req.Clone(req.Context())
	// http.NoBody is a non-nil reader for "there is no body", and
	// http.NewRequest does not give it a GetBody
	if req.Body == nil || req.Body == http.NoBody {
		retry.Body = nil
		return retry, nil
	}
	if req.GetBody == nil {
		return nil, errRequestBodyNotReplayable
	}
	body, err := req.GetBody()
	if err != nil {
		return nil, fmt.Errorf("recreate request body: %w", err)
	}
	retry.Body = body
	return retry, nil
}

func isRetriableError(err error) bool {
	if err == nil {
		return false
	}
	var dnsErr *net.DNSError
	if errors.As(err, &dnsErr) {
		return true
	}
	// no route is a statement about this instant, not about the host
	if errors.Is(err, syscall.EHOSTUNREACH) || errors.Is(err, syscall.ENETUNREACH) {
		return true
	}
	var opErr *net.OpError
	if errors.As(err, &opErr) {
		return opErr.Timeout() || strings.Contains(opErr.Error(), "connection refused")
	}
	s := err.Error()
	return strings.Contains(s, "no such host") ||
		strings.Contains(s, "connection reset") ||
		strings.Contains(s, "i/o timeout")
}

// returns a WebSocket dialer using protected sockets and shared TLS policy
func NewWebSocketDialer(handshakeTimeout time.Duration, lookups ...Lookup) ws.Dialer {
	if handshakeTimeout <= 0 {
		handshakeTimeout = defaultWebSocketTimeout
	}
	return ws.Dialer{
		NetDialContext:   NewDialer(lookups...).DialContext,
		TLSClientConfig:  newTLSConfig(),
		HandshakeTimeout: handshakeTimeout,
	}
}

// formats an upstream HTTP error while bounding and redacting the body
func StatusError(base error, resp *http.Response, limit int64) error {
	if limit <= 0 {
		limit = defaultStatusBodyLimit
	}
	body, _ := io.ReadAll(io.LimitReader(resp.Body, limit))
	bodyText := redactSensitive(strings.TrimSpace(string(body)))
	if bodyText == "" {
		return fmt.Errorf("%w: status %d", base, resp.StatusCode)
	}
	return fmt.Errorf("%w: status %d: %s", base, resp.StatusCode, bodyText)
}

// removes common token-like values from provider error text
func redactSensitive(text string) string {
	text = sensitiveBearerRE.ReplaceAllString(text, "${1}<redacted>")
	return sensitiveFieldRE.ReplaceAllString(text, "${1}<redacted>")
}

type ProxyDialer struct {
	dialer *Dialer
}

// connects to the address on the named network using a protected socket
func (d *ProxyDialer) Dial(network, addr string) (net.Conn, error) {
	return d.dialer.Dial(network, addr)
}

func NewProxyDialer(lookups ...Lookup) *ProxyDialer {
	return &ProxyDialer{dialer: NewDialer(lookups...)}
}
