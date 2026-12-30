// package room is the configuration of a room and both ends in it: a Dialer on
// the client and a Listener on the server
package room

import (
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/crossloom/crossloom/pkg/crossloom"

	"github.com/crossloom/crossloom/transport/rtc/internal/auth"
	"github.com/crossloom/crossloom/transport/rtc/internal/control"
	"github.com/crossloom/crossloom/transport/rtc/internal/engine"
	"github.com/crossloom/crossloom/transport/rtc/internal/engine/builtin"
	"github.com/crossloom/crossloom/transport/rtc/internal/runtime"
	"github.com/crossloom/crossloom/transport/rtc/internal/transport"
	"github.com/crossloom/crossloom/transport/rtc/internal/transport/datachannel"
	"github.com/crossloom/crossloom/transport/rtc/internal/transport/seichannel"
	"github.com/crossloom/crossloom/transport/rtc/internal/transport/videochannel"
	"github.com/crossloom/crossloom/transport/rtc/internal/transport/vp8channel"
	"github.com/crossloom/crossloom/transport/rtc/internal/tunnelcore"
)

func init() {
	builtin.RegisterDefaults()
	transport.Register("datachannel", datachannel.New)
	transport.Register("vp8channel", vp8channel.New)
	transport.Register("seichannel", seichannel.New)
	transport.Register("videochannel", videochannel.New)
}

type Common struct {
	Service crossloom.Spec `json:"service"`
	Channel crossloom.Spec `json:"channel"`
	// rooms within a room: the ends of another id are not heard
	ChannelID string `json:"channel_id"`
	DNS       string `json:"dns"`
	DTLS      string `json:"dtls"`
	ICE       struct {
		LocalIP string `json:"local_ip"`
		Ports   string `json:"ports"`
	} `json:"ice"`
	Liveness *struct {
		Interval crossloom.Duration `json:"interval"`
		Timeout  crossloom.Duration `json:"timeout"`
		Failures int                `json:"failures"`
	} `json:"liveness"`
	Traffic struct {
		MaxSize  int                `json:"max_size"`
		MinDelay crossloom.Duration `json:"min_delay"`
		MaxDelay crossloom.Duration `json:"max_delay"`
	} `json:"traffic"`
	// leave the room after this and join it again
	SessionTime crossloom.Duration `json:"session_time"`
}

type service struct {
	Room  string `json:"room"`
	Token string `json:"token"`
	// of bitrix24, the server
	PairURL  string `json:"pair_url"`
	PairKey  string `json:"pair_key"`
	PairFile string `json:"pair_file"`
	// of bitrix24, the client
	GuestFile string `json:"guest_file"`
	// of direct
	Engine string `json:"engine"`
	URL    string `json:"url"`
}

const (
	noToken = iota
	mayToken
	needsToken
)

// services by the token they take and, if there is only one, their channel
var services = map[string]struct {
	token   int
	channel string
}{
	"jitsi": {}, "telemost": {}, "salutejazz": {}, "mtslink": {}, "vkteams": {},
	"wbstream": {token: mayToken},
	"vkcalls":  {token: mayToken},
	"max":      {token: needsToken},
	"dion":     {channel: "vp8channel"},
	"ktalk":    {channel: "datachannel"},
	"bitrix24": {channel: "datachannel"},
}

func (c *Common) link(server bool) (tunnelcore.LinkConfig, error) {
	l := tunnelcore.LinkConfig{
		ChannelID: c.ChannelID, DNSServer: c.DNS, DTLSProfile: engine.DTLSProfile(c.DTLS),
		Traffic: transport.TrafficConfig{
			MaxPayloadSize: c.Traffic.MaxSize,
			MinDelay:       time.Duration(c.Traffic.MinDelay), MaxDelay: time.Duration(c.Traffic.MaxDelay),
		},
	}
	if t := l.Traffic; t.MaxPayloadSize != 0 && t.MaxPayloadSize < runtime.MinSmuxWirePayload {
		return l, fmt.Errorf("traffic: max_size must be at least %d", runtime.MinSmuxWirePayload)
	} else if t.MaxDelay < t.MinDelay {
		return l, errors.New("traffic: max_delay must not be less than min_delay")
	}
	if err := c.service(&l, server); err != nil {
		return l, fmt.Errorf("service: %w", err)
	}
	if err := engine.ValidateDTLSProfile(l.DTLSProfile); err != nil {
		return l, fmt.Errorf("dtls: %w", err)
	}
	var err error
	if l.ICELocalIP, err = engine.ParseICELocalIP(c.ICE.LocalIP); err != nil {
		return l, err
	}
	if l.ICEUDPPorts, err = engine.ParseICEUDPPorts(c.ICE.Ports); err != nil {
		return l, err
	}
	if l.Options, err = options(c.Channel); err != nil {
		return l, fmt.Errorf("channel: %w", err)
	}
	return l, nil
}

func (c *Common) service(l *tunnelcore.LinkConfig, server bool) error {
	var s service
	if err := crossloom.DecodeSettings(c.Service.Settings, &s); err != nil {
		return err
	}
	name := c.Service.Type
	if name == "" {
		return errors.New("type is required")
	}
	pair := auth.HostPair{URL: s.PairURL, Key: s.PairKey, File: s.PairFile}
	l.Provider, l.RoomURL = name, s.Room
	if name == "direct" {
		if s.URL == "" || s.Engine == "" {
			return errors.New("direct needs engine and url")
		}
		if pair != (auth.HostPair{}) || s.GuestFile != "" {
			return errors.New("pair_url, pair_key, pair_file and guest_file are for bitrix24")
		}
		l.Provider, l.Engine, l.URL, l.Token = "none", s.Engine, s.URL, s.Token
		return nil
	}
	known, ok := services[name]
	switch {
	case !ok:
		return fmt.Errorf("unknown type %q", name)
	case s.Room == "":
		return errors.New("room is required")
	case s.Engine != "" || s.URL != "":
		return errors.New("engine and url are for direct")
	case s.Token != "" && known.token == noToken:
		return fmt.Errorf("%s takes no token", name)
	case s.Token == "" && known.token == needsToken:
		return fmt.Errorf("%s needs a token", name)
	case known.channel != "" && c.Channel.Type != known.channel:
		return fmt.Errorf("%s carries only %s", name, known.channel)
	case pair != (auth.HostPair{}) && (name != "bitrix24" || !server):
		return errors.New("pair_url, pair_key and pair_file are for the server of bitrix24")
	case s.GuestFile != "" && (name != "bitrix24" || server):
		return errors.New("guest_file is for the client of bitrix24")
	case name == "bitrix24" && server && ((s.PairURL == "") == (s.PairFile == "") || (s.PairURL == "") != (s.PairKey == "")):
		return errors.New("bitrix24 needs pair_url and pair_key, or pair_file")
	}
	l.ProviderToken, l.HostPair, l.GuestFile = s.Token, pair, s.GuestFile
	return nil
}

func (c *Common) liveness() (control.Config, error) {
	l := control.Config{Interval: control.DefaultInterval, Failures: control.DefaultFailures}
	if s := c.Liveness; s != nil {
		if s.Interval == 0 || s.Timeout == 0 || s.Failures < 1 {
			return l, errors.New("liveness needs interval, timeout and failures")
		}
		l.Interval, l.Timeout, l.Failures = time.Duration(s.Interval), time.Duration(s.Timeout), s.Failures
	}
	return l, nil
}

func options(spec crossloom.Spec) (transport.Options, error) {
	switch spec.Type {
	case "datachannel":
		return nil, crossloom.DecodeSettings(spec.Settings, &struct{}{})
	case "vp8channel":
		var s struct {
			FPS       int `json:"fps"`
			BatchSize int `json:"batch_size"`
		}
		if err := decode(spec.Settings, &s); err != nil {
			return nil, err
		}
		if s.BatchSize < 1 {
			return nil, errors.New("batch_size is required")
		}
		return vp8channel.Options{FPS: s.FPS, BatchSize: s.BatchSize}, checkFPS(s.FPS)
	case "seichannel":
		var s struct {
			FPS          int                `json:"fps"`
			BatchSize    int                `json:"batch_size"`
			FragmentSize int                `json:"fragment_size"`
			AckTimeout   crossloom.Duration `json:"ack_timeout"`
		}
		if err := decode(spec.Settings, &s); err != nil {
			return nil, err
		}
		ack := int(time.Duration(s.AckTimeout) / time.Millisecond)
		if s.BatchSize < 1 || s.FragmentSize < 1 || s.FragmentSize > 60000 || ack < 1 {
			return nil, errors.New("batch_size, fragment_size up to 60000 and ack_timeout are required")
		}
		return seichannel.Options{
			FPS: s.FPS, BatchSize: s.BatchSize, FragmentSize: s.FragmentSize, AckTimeoutMS: ack,
		}, checkFPS(s.FPS)
	case "videochannel":
		return videoOptions(spec.Settings)
	case "":
		return nil, errors.New("type is required")
	}
	return nil, fmt.Errorf("unknown type %q", spec.Type)
}

func videoOptions(raw json.RawMessage) (transport.Options, error) {
	var s struct {
		FPS   int            `json:"fps"`
		Codec crossloom.Spec `json:"codec"`
	}
	if err := decode(raw, &s); err != nil {
		return nil, err
	}
	o := videochannel.Options{FPS: s.FPS, Codec: s.Codec.Type}
	switch s.Codec.Type {
	case "qrcode":
		var q struct {
			Width    int    `json:"width"`
			Height   int    `json:"height"`
			Size     int    `json:"size"`
			Recovery string `json:"recovery"`
		}
		if err := decode(s.Codec.Settings, &q); err != nil {
			return nil, err
		}
		if min(q.Width, q.Height) < 16 || max(q.Width, q.Height) > 8192 || q.Size < 0 {
			return nil, errors.New("qrcode needs width and height within 16-8192")
		}
		switch q.Recovery {
		case "low", "medium", "high", "highest":
		default:
			return nil, errors.New("recovery must be low, medium, high or highest")
		}
		o.Width, o.Height, o.QRSize, o.QRRecovery = q.Width, q.Height, q.Size, q.Recovery
	case "tile":
		var t struct {
			Module int `json:"module"`
			Parity int `json:"parity"`
		}
		if err := decode(s.Codec.Settings, &t); err != nil {
			return nil, err
		}
		if t.Module < 1 || t.Module > 270 || t.Parity < 0 || t.Parity > 200 {
			return nil, errors.New("tile needs module within 1-270 and parity within 0-200")
		}
		o.TileModule, o.TileRS = t.Module, t.Parity
	default:
		return nil, errors.New("codec must be qrcode or tile")
	}
	return o, checkFPS(s.FPS)
}

func checkFPS(fps int) error {
	if fps < 1 || fps > transport.MaxFPS {
		return fmt.Errorf("fps must be within 1-%d", transport.MaxFPS)
	}
	return nil
}

func decode(raw json.RawMessage, v any) error { return crossloom.DecodeSettings(raw, v) }
