package mtslink

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
)

// MTS Link's SFU ("odin" in its answers) speaks SDP over plain HTTP, measured
// against the live service on 2026-10-11

var (
	ErrJoinRefused = errors.New("mtslink: the SFU refused the join")
	ErrNoAnswer    = errors.New("mtslink: the room join did not answer an SDP")
	ErrNoPeerID    = errors.New("mtslink: the answer named no peer")
)

const (
	// bounds a signaling reply: an answer to the fourteen sections the web
	// client offers is forty kilobytes
	maxSignalBody = 1 << 20
	// how much of a refusal's body an error carries
	maxRefusalText = 200
	// the body of the pin the web client sends after a join: no stream held in
	// a slot, the SFU fills them as it sees fit
	pinNothing = `{"streams":[""]}`
	// what the join asks the SFU to take from the published track, in the
	// service's own spelling
	publishCodec = "vp9"
)

// the provider's room join with what describes the offer added
func offerURL(join, audioPlayerMid string) (string, error) {
	u, err := url.Parse(join)
	if err != nil || u.Scheme == "" || u.Host == "" {
		return "", fmt.Errorf("%w: the join URL does not parse", ErrNoEndpoint)
	}
	q := u.Query()
	q.Set("twcc", "true")
	q.Set("originMid", audioPlayerMid)
	q.Set("preferredPublishCodec", publishCodec)
	u.RawQuery = q.Encode()
	return u.String(), nil
}

// POSTs the offer and returns the answer's SDP
func joinOffer(ctx context.Context, client *http.Client, joinURL, offer string) (string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, joinURL, strings.NewReader(offer))
	if err != nil {
		return "", fmt.Errorf("mtslink: join request: %w", err)
	}
	req.Header.Set("Content-Type", "application/sdp")
	resp, err := client.Do(req)
	if err != nil {
		return "", fmt.Errorf("mtslink: join: %w", redactURL(err))
	}
	defer func() { _ = resp.Body.Close() }()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, maxSignalBody))
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("%w: status %d: %s", ErrJoinRefused, resp.StatusCode, refusalText(body))
	}
	answer := string(body)
	if !strings.HasPrefix(answer, "v=0") {
		return "", ErrNoAnswer
	}
	return answer, nil
}

// the first line of a refusal, bounded and printable
func refusalText(body []byte) string {
	line, _, _ := strings.Cut(strings.TrimSpace(string(body)), "\n")
	line = strings.Map(func(r rune) rune {
		if r < ' ' || r == 0x7f {
			return -1
		}
		return r
	}, line)
	if len(line) > maxRefusalText {
		line = line[:maxRefusalText]
	}
	return line
}

// keeps a transport error's reason and drops its URL: the join's carries both
// of the guest's tokens
func redactURL(err error) error {
	var uerr *url.Error
	if errors.As(err, &uerr) {
		return fmt.Errorf("%s: %w", uerr.Op, uerr.Err)
	}
	return err
}

// the peer an answer names: its session name, the `s=` line
func peerOf(answer string) string {
	for _, line := range strings.Split(answer, "\n") {
		id, ok := strings.CutPrefix(strings.TrimSpace(line), "s=")
		if !ok {
			continue
		}
		if id == "" || id == "-" || strings.ContainsAny(id, "/?#% \t") {
			return ""
		}
		return id
	}
	return ""
}

// sends the pin the web client sends after a join
func pinPeer(ctx context.Context, client *http.Client, joinURL, peerID string) error {
	u, err := url.Parse(joinURL)
	if err != nil {
		return fmt.Errorf("mtslink: pin url: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost,
		u.Scheme+"://"+u.Host+"/rtc/peer/"+peerID+"/pin", strings.NewReader(pinNothing))
	if err != nil {
		return fmt.Errorf("mtslink: pin request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("mtslink: pin: %w", redactURL(err))
	}
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxSignalBody))
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("mtslink: pin: status %d", resp.StatusCode)
	}
	return nil
}

// removes the guest's conference from the room's list
func takeBack(ctx context.Context, client *http.Client, gateway, conferenceID, cookies string) error {
	if gateway == "" || conferenceID == "" || strings.Trim(conferenceID, "0123456789") != "" {
		return nil
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodDelete, gateway+"/api/conferences/"+conferenceID, http.NoBody)
	if err != nil {
		return fmt.Errorf("mtslink: leave request: %w", err)
	}
	if cookies != "" {
		req.Header.Set("Cookie", cookies)
	}
	resp, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("mtslink: leave: %w", redactURL(err))
	}
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxSignalBody))
	return nil
}
