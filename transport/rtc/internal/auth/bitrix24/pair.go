package bitrix24

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"runtime"
	"strconv"
	"time"

	"github.com/crossloom/crossloom/transport/rtc/internal/auth"
)

const (
	windowsOS = "windows" // whose files have no such mode bits

	PairKeyHeader = "X-Olcrtc-Pair-Key"

	maxTokenBytes  = 4096
	maxReuseSecs   = 86400
	maxPairBytes   = 64 << 10
	maxRetryAfter  = 60
	sharedModeBits = 0o077

	stepAsk  = "ask for a pair"
	stepFile = "pair file"
)

var (
	tokenRE = regexp.MustCompile(`^[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+$`)

	errPairSource   = errors.New("pair url is not https")
	errPairKey      = errors.New("no pair key")
	errPairFileMode = errors.New("the file is open to group or others")
	errHeldOff      = errors.New("the platform asked to wait")
)

// what a host joins with, and for how long it may be used again without asking
type Pair struct {
	CallToken string `json:"call_token"`
	UserToken string `json:"user_token"`
	ReuseSecs int    `json:"reuse_secs"`
}

func (p Pair) usable() bool {
	token := func(t string) bool { return len(t) <= maxTokenBytes && tokenRE.MatchString(t) }
	return token(p.CallToken) && token(p.UserToken) && p.ReuseSecs >= 0 && p.ReuseSecs <= maxReuseSecs
}

type pairKey struct {
	source auth.HostPair
	room   string
}

// the last answer for a source and a room, and the time before which the
// platform asked not to be asked again
type heldPair struct {
	pair        Pair
	got         time.Time
	has         bool
	noAskBefore time.Time
}

// says whether the pair may be used without asking
func (h heldPair) fresh(now time.Time) bool {
	return h.has && now.Sub(h.got) < time.Duration(h.pair.ReuseSecs)*time.Second
}

func (p *Provider) clock() time.Time {
	if p.now != nil {
		return p.now()
	}
	return time.Now()
}

func (p *Provider) held(key pairKey) heldPair {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.pairs[key]
}

func (p *Provider) hold(key pairKey, h heldPair) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.pairs == nil {
		p.pairs = make(map[pairKey]heldPair)
	}
	p.pairs[key] = h
}

// forgets the pair, not the time the platform asked to be left alone for
func (p *Provider) drop(key pairKey) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if h, ok := p.pairs[key]; ok {
		p.pairs[key] = heldPair{noAskBefore: h.noAskBefore}
	}
}

// gives the pair to join with: a file's as it reads now, else the held one
// while the answer allows, else a new answer, else the held one of any age
func (f *flight) pair(ctx context.Context, key pairKey) (Pair, error) {
	if key.source.URL == "" {
		return readPairFile(key.source.File)
	}
	h := f.p.held(key)
	now := f.p.clock()
	if h.fresh(now) {
		return h.pair, nil
	}
	err := fmt.Errorf("%w: %s: %w", ErrUnreachable, stepAsk, errHeldOff)
	if !now.Before(h.noAskBefore) {
		var (
			pair Pair
			wait time.Duration
		)
		pair, wait, err = f.askPair(ctx, key.source.URL, key.source.Key)
		switch {
		case err == nil:
			f.p.hold(key, heldPair{pair: pair, got: f.p.clock(), has: true})
			return pair, nil
		case errors.Is(err, ErrPairRefused):
			f.p.drop(key)
			return Pair{}, err
		case wait > 0:
			h.noAskBefore = f.p.clock().Add(wait)
			f.p.hold(key, h)
		}
	}
	if h.has {
		return h.pair, nil
	}
	return Pair{}, err
}

func askBody(room string) string {
	raw, err := json.Marshal(struct {
		Room string `json:"room"`
	}{Room: room})
	if err != nil {
		return ""
	}
	return string(raw)
}

func (f *flight) askPair(ctx context.Context, source, key string) (Pair, time.Duration, error) {
	u, err := url.Parse(source)
	if err != nil || u.Scheme != "https" || u.Host == "" {
		return Pair{}, 0, fmt.Errorf("%w: %s: %w", ErrPairRefused, stepAsk, errPairSource)
	}
	if key == "" {
		return Pair{}, 0, fmt.Errorf("%w: %s: %w", ErrPairRefused, stepAsk, errPairKey)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, source, bytes.NewReader([]byte(askBody(f.room.ID()))))
	if err != nil {
		return Pair{}, 0, fmt.Errorf("%w: build request: %w", ErrUnreachable, err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	req.Header.Set(PairKeyHeader, key)
	// the client follows no redirect, so the key goes to this host only
	got, err := send(f.client, req, stepAsk)
	if err != nil {
		return Pair{}, 0, err
	}
	switch {
	case got.status == http.StatusTooManyRequests || got.status == http.StatusServiceUnavailable:
		return Pair{}, retryAfter(got.header), badStatus(ErrUnreachable, stepAsk, got.status)
	case got.status >= 400 && got.status < 500:
		return Pair{}, 0, badStatus(ErrPairRefused, stepAsk, got.status)
	case got.status != http.StatusOK:
		return Pair{}, 0, badStatus(ErrUnreachable, stepAsk, got.status)
	}
	var pair Pair
	if json.Unmarshal(got.body, &pair) != nil || !pair.usable() {
		// the decoder's error can quote the body, which holds the tokens
		return Pair{}, 0, fmt.Errorf("%w: %s: %w", ErrUnreachable, stepAsk, errBadAnswer)
	}
	return pair, 0, nil
}

func retryAfter(h http.Header) time.Duration {
	secs, err := strconv.Atoi(h.Get("Retry-After"))
	if err != nil || secs <= 0 {
		return 0
	}
	return time.Duration(min(secs, maxRetryAfter)) * time.Second
}

func readPairFile(path string) (Pair, error) {
	refused := func(cause error) error {
		return fmt.Errorf("%w: %s: %w", ErrPairRefused, stepFile, cause)
	}
	file, err := os.Open(path)
	if err != nil {
		return Pair{}, refused(err)
	}
	defer func() { _ = file.Close() }()
	info, err := file.Stat()
	if err != nil {
		return Pair{}, refused(err)
	}
	// Windows has no such bits to speak of
	if runtime.GOOS != windowsOS && info.Mode().Perm()&sharedModeBits != 0 {
		return Pair{}, refused(errPairFileMode)
	}
	var pair Pair
	if json.NewDecoder(io.LimitReader(file, maxPairBytes)).Decode(&pair) != nil || !pair.usable() {
		return Pair{}, refused(errBadAnswer)
	}
	return pair, nil
}
