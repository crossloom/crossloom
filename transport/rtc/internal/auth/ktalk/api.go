package ktalk

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
)

const bodyLimit = 1 << 20

var (
	ErrGuestsRefused    = errors.New("ktalk: guests refused")
	ErrSpaceUnknown     = errors.New("ktalk: space unknown")
	ErrUnreachable      = errors.New("ktalk: service unreachable")
	ErrInvalidRoomURL   = errors.New("ktalk: invalid room link (expected https://<space>.ktalk.ru/<room>)")
	errUnexpectedStatus = errors.New("unexpected status")
	errBadAnswer        = errors.New("answer lacks what the call needs")
	errBadToken         = errors.New("session token has an unexpected shape")
)

// names which of the three requests a status belongs to, since the same status
// is a different class on each
type call int

const (
	callContext call = iota
	callSession
	callRoom
)

// sends the guest path's requests on one client (one cookie jar)
type caller struct {
	client *http.Client
	base   string // scheme and host the requests go to
	origin string // "https://<host>" of the link, what the browser would say
}

// maps a non-200 status of a call to its class. 408, 425 and 429 are the
// unreachable class on every call
func classify(c call, status int) error {
	switch {
	case status >= 500, status == http.StatusRequestTimeout, status == http.StatusTooEarly,
		status == http.StatusTooManyRequests:
		// the service asks to be tried later: neither a refusal nor an unknown
		// space
		return ErrUnreachable
	case c == callContext && status >= 300 && status < 500:
		return ErrSpaceUnknown
	case c != callContext && status >= 400 && status < 500:
		return ErrGuestsRefused
	default:
		return ErrUnreachable
	}
}

// sends one request and decodes a 200 JSON answer into out (nil: the body is
// dropped)
func (c *caller) do(ctx context.Context, which call, method, path, authz string, body, out any) error {
	var rd io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			return fmt.Errorf("%w: encode request: %w", ErrUnreachable, err)
		}
		rd = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.base+path, rd)
	if err != nil {
		return fmt.Errorf("%w: build request: %w", ErrUnreachable, err)
	}
	browserHeaders(req.Header, c.origin, body != nil)
	if authz != "" {
		req.Header.Set("Authorization", authz)
	}
	resp, err := c.client.Do(req)
	if err != nil {
		var ue *url.Error
		if errors.As(err, &ue) {
			err = ue.Err
		}
		return fmt.Errorf("%w: %s: %w", ErrUnreachable, method, err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, bodyLimit))
		return fmt.Errorf("%w: %w %d", classify(which, resp.StatusCode), errUnexpectedStatus, resp.StatusCode)
	}
	if out == nil {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, bodyLimit))
		return nil
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, bodyLimit)).Decode(out); err != nil {
		return fmt.Errorf("%w: decode answer: %w", ErrUnreachable, err)
	}
	return nil
}
