package loomrtc

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"strconv"
	"time"

	"github.com/crossloom/crossloom/pkg/crossloom"

	"github.com/crossloom/crossloom/transport/rtc/internal/room"
	"github.com/crossloom/crossloom/transport/rtc/internal/server"
	"github.com/crossloom/crossloom/transport/rtc/internal/tunnelcore"
)

type inboundSettings struct {
	room.ListenerSettings
	// the key of the client is its user key
	Auth bool `json:"auth"`
	// how long a stream has to send its request; 0 waits forever
	RequestTimeout crossloom.Duration `json:"request_timeout"`
	// end a udp flow that is silent for so long; 0 never
	UDPTimeout crossloom.Duration `json:"udp_timeout"`
}

type inbound struct {
	inboundSettings
	l *room.Listener
}

func newInbound(raw json.RawMessage) (crossloom.Inbound, error) {
	in := &inbound{}
	if err := crossloom.DecodeSettings(raw, &in.inboundSettings); err != nil {
		return nil, fmt.Errorf("loomrtc: %w", err)
	}
	var err error
	if in.l, err = in.New(time.Duration(in.UDPTimeout)); err != nil {
		return nil, fmt.Errorf("loomrtc: %w", err)
	}
	return in, nil
}

func (in *inbound) Start(ctx context.Context, h crossloom.Handler) error {
	return in.l.Start(
		func(key string, s *tunnelcore.Stream) {
			dest, err := in.read(s)
			if err != nil {
				s.Close()
				return
			}
			h.HandleTCP(ctx, &conn{s}, &crossloom.Metadata{Dest: dest, Key: in.user(key)})
		},
		func(key string, f *server.Flow) {
			h.HandleUDP(ctx, f, &crossloom.Metadata{Dest: f.Target(), Key: in.user(key)})
		})
}

func (in *inbound) Close() error { return in.l.Close() }

func (in *inbound) user(key string) string {
	if in.Auth {
		return key
	}
	return ""
}

// the client sends nothing more until it has the answer
func (in *inbound) read(s *tunnelcore.Stream) (crossloom.Addr, error) {
	if in.RequestTimeout > 0 {
		_ = s.SetReadDeadline(time.Now().Add(time.Duration(in.RequestTimeout)))
	}
	var q request
	if err := json.NewDecoder(io.LimitReader(s, 4096)).Decode(&q); err != nil {
		return crossloom.Addr{}, err
	}
	if q.Cmd != "connect" {
		return crossloom.Addr{}, fmt.Errorf("unknown command %q", q.Cmd)
	}
	_ = s.SetReadDeadline(time.Time{})
	return crossloom.ParseAddr(net.JoinHostPort(q.Addr, strconv.Itoa(q.Port)))
}

type conn struct{ *tunnelcore.Stream }

func (c *conn) Reply(err error) error {
	_, werr := c.Write([]byte{codeOf(err)})
	return werr
}
