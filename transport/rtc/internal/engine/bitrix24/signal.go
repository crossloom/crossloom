// portions adapted from kulikov0/whitelist-bypass (MIT), its LiveKit JSON
// client

package bitrix24

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/crossloom/crossloom/transport/rtc/internal/ws"

	authbx "github.com/crossloom/crossloom/transport/rtc/internal/auth/bitrix24"
	"github.com/crossloom/crossloom/transport/rtc/internal/logger"
)

const (
	defaultPingEvery = 5 * time.Second
	writeTimeout     = 15 * time.Second
	closeFrameWait   = 300 * time.Millisecond
	// caps one signaling frame; gorilla reads without a limit
	readLimit = 8 << 20
)

var (
	errRoomNotFound = errors.New("bitrix24: media room not found")
	errMediaURL     = errors.New("bitrix24: media server URL is not a plain wss URL")
)

// the signalling address, its query in the order the web client sends it
func signalURL(mediaServerURL, roomData string) (string, error) {
	u, err := url.Parse(mediaServerURL)
	if err != nil || u.Scheme != "wss" || u.Host == "" || strings.ContainsRune(mediaServerURL, '?') {
		return "", errMediaURL
	}
	return mediaServerURL + "?auto_subscribe=1&sdk=js&version=1.6.7&protocol=8&roomData=" +
		url.QueryEscape(roomData) + "&clientVersion=1.0.0&clientPlatform=web", nil
}

// what the web client's upgrade carries: no credential, the address holds it
func signalHeader(origin string) http.Header {
	h := http.Header{}
	h.Set("User-Agent", authbx.UserAgent)
	h.Set("Accept-Language", authbx.AcceptLanguage)
	h.Set("Cache-Control", "no-cache")
	h.Set("Pragma", "no-cache")
	h.Set("Origin", origin)
	return h
}

type signal struct {
	conn    *ws.Conn
	writeMu sync.Mutex
	// when the last frame was read, in Unix nanoseconds
	lastFrame atomic.Int64
	done      chan struct{}
	closeOnce sync.Once
}

func dialSignal(ctx context.Context, d *ws.Dialer, addr string, h http.Header) (*signal, error) {
	conn, resp, err := d.DialContext(ctx, addr, h)
	if resp != nil && resp.Body != nil {
		defer func() { _ = resp.Body.Close() }()
	}
	if err != nil {
		switch {
		case resp == nil:
			err = fmt.Errorf("bitrix24: dial signalling: %w", err)
		case resp.StatusCode == http.StatusNotFound:
			err = errRoomNotFound
		default:
			err = fmt.Errorf("bitrix24: dial signalling: status %d: %w", resp.StatusCode, err)
		}
		var host string
		if u, bad := url.Parse(addr); bad == nil {
			host = u.Hostname()
		}
		return nil, authbx.Withhold(err, addr, host)
	}
	conn.SetReadLimit(readLimit)
	s := &signal{conn: conn, done: make(chan struct{})}
	s.lastFrame.Store(time.Now().UnixNano())
	return s, nil
}

func (s *signal) send(frame []byte) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	if err := s.conn.SetWriteDeadline(time.Now().Add(writeTimeout)); err != nil {
		failed := fmt.Errorf("bitrix24: signalling deadline: %w", err)
		return authbx.Withhold(failed)
	}
	if err := s.conn.WriteMessage(ws.TextMessage, frame); err != nil {
		failed := fmt.Errorf("bitrix24: signalling write: %w", err)
		return authbx.Withhold(failed)
	}
	return nil
}

func (s *signal) run(onFrame func(serverFrame)) {
	for {
		_, data, err := s.conn.ReadMessage()
		if err != nil {
			return
		}
		s.lastFrame.Store(time.Now().UnixNano())
		f, err := decodeFrame(data)
		if err != nil {
			logger.Debugf("bitrix24: a frame could not be read")
			continue
		}
		if f.Kind == frameUnknown {
			logger.Debugf("bitrix24: passing over a %q frame", f.Key)
		} else {
			logger.Verbosef("bitrix24: a %s frame", f.Kind)
		}
		onFrame(f)
	}
}

func (s *signal) silentFor() time.Duration {
	return time.Since(time.Unix(0, s.lastFrame.Load()))
}

func pingEvery(j joinInfo) time.Duration {
	if j.PingInterval > 0 {
		return j.PingInterval
	}
	return defaultPingEvery
}

// sends a ping every interval until the socket is closed or refuses one
func (s *signal) ping(interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-s.done:
			return
		case <-ticker.C:
			if err := s.send(encodePing(time.Now().UnixMilli())); err != nil {
				return
			}
		}
	}
}

// says goodbye with a normal close frame and drops the socket
func (s *signal) close() {
	s.closeOnce.Do(func() {
		close(s.done)
		_ = s.conn.WriteControl(ws.CloseMessage,
			ws.FormatCloseMessage(ws.CloseNormalClosure, ""), time.Now().Add(closeFrameWait))
		_ = s.conn.Close()
	})
}
