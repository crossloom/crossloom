package room

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"time"

	"github.com/crossloom/crossloom/pkg/crossloom"
	"github.com/crossloom/crossloom/transport/internal/pool"

	"github.com/crossloom/crossloom/transport/rtc/internal/client"
	"github.com/crossloom/crossloom/transport/rtc/internal/uuid"
)

type DialerSettings struct {
	Common
	Key       string `json:"key"`
	ServerKey string `json:"server_key"`
	// instead of service, channel and both keys
	Link string `json:"link"`
	pool.Settings
}

// opens streams through the participants of a pool
type Dialer struct{ pool *pool.Pool }

func (s *DialerSettings) New(udpTimeout time.Duration) (*Dialer, error) {
	if s.Link != "" {
		if err := s.follow(); err != nil {
			return nil, err
		}
	}
	if !isKey(s.Key) || s.ServerKey != "" && !isKey(s.ServerKey) {
		return nil, errors.New("key and server_key are 64 hex digits, key is required")
	}
	if err := s.Settings.Check(); err != nil {
		return nil, err
	}
	l, err := s.Common.link(false)
	if err != nil {
		return nil, err
	}
	liveness, err := s.liveness()
	if err != nil {
		return nil, err
	}
	cfg := client.Config{
		LinkConfig: l, Transport: s.Channel.Type, KeyHex: s.Key, ServerKey: s.ServerKey,
		Liveness: liveness, MaxAge: time.Duration(s.SessionTime),
		ReadyTimeout: time.Duration(s.HandshakeTimeout), UDPTimeout: udpTimeout,
	}
	return &Dialer{pool.New(s.Settings, func(ctx context.Context) (pool.Conn, error) {
		cfg := cfg
		cfg.DeviceID = uuid.New()
		return client.Join(ctx, cfg)
	})}, nil
}

func (s *DialerSettings) follow() error {
	if s.Service.Type != "" || s.Channel.Type != "" || s.Key != "" || s.ServerKey != "" {
		return errors.New("link is instead of service, channel, key and server_key")
	}
	l, err := parseLink(s.Link)
	if err != nil {
		return err
	}
	s.Key, s.ServerKey = l.key, l.serverKey
	if s.Service.Type = l.provider; l.provider == "myteam" {
		s.Service.Type = "vkteams"
	}
	s.Service.Settings, _ = json.Marshal(map[string]string{"room": l.room})
	s.Channel.Type = l.transport
	// what olcrtc has when nothing is set
	switch l.transport {
	case "vp8channel":
		s.Channel.Settings, _ = json.Marshal(map[string]int{"fps": l.fps, "batch_size": l.batch})
	case "seichannel":
		s.Channel.Settings = json.RawMessage(`{"fps":30,"batch_size":64,"fragment_size":900,"ack_timeout":"2s"}`)
	case "videochannel":
		s.Channel.Settings = json.RawMessage(
			`{"fps":30,"codec":{"type":"qrcode","settings":{"width":1920,"height":1080,"recovery":"low"}}}`)
	}
	return nil
}

func (d *Dialer) Dial(ctx context.Context) (net.Conn, error) { return d.pool.Dial(ctx) }

func (d *Dialer) Close() error { return d.pool.Close() }

// keeps its participant in the room until it is closed
type UDP struct {
	*client.UDP
	hold net.Conn
}

func (u *UDP) Close() error { return u.hold.Close() }

type holder struct {
	net.Conn
	u *client.UDP
}

func (h *holder) CloseWrite() error { return nil }
func (h *holder) Close() error      { return h.u.Close() }

func (d *Dialer) ListenUDP(ctx context.Context) (*UDP, error) {
	var u *client.UDP
	hold, err := d.pool.Do(ctx, func(c pool.Conn) (pool.Stream, error) {
		var err error
		if u, err = c.(*client.Client).ListenUDP(ctx); err != nil {
			return nil, err
		}
		return &holder{u: u}, nil
	})
	if err != nil {
		return nil, err
	}
	return &UDP{u, hold}, nil
}

var _ crossloom.PacketConn = (*UDP)(nil)
