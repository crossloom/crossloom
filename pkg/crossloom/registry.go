package crossloom

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"sync"
	"time"
)

// Spec selects a module type and its settings.
type Spec struct {
	Type     string          `json:"type"`
	Settings json.RawMessage `json:"settings,omitempty"`
}

type (
	InboundFactory  func(settings json.RawMessage) (Inbound, error)
	OutboundFactory func(settings json.RawMessage) (Outbound, error)
	DialerFactory   func(settings json.RawMessage) (Dialer, error)
	ListenerFactory func(settings json.RawMessage) (Listener, error)
)

// TransportFactories builds both sides of a transport. Either may be nil
// for a transport that only has one side.
type TransportFactories struct {
	Dialer   DialerFactory
	Listener ListenerFactory
}

var registry struct {
	sync.RWMutex
	inbounds   map[string]InboundFactory
	outbounds  map[string]OutboundFactory
	transports map[string]TransportFactories
}

func register[T any](m *map[string]T, kind, name string, f T) {
	registry.Lock()
	defer registry.Unlock()
	if name == "" {
		panic("crossloom: empty " + kind + " name")
	}
	if *m == nil {
		*m = make(map[string]T)
	}
	if _, ok := (*m)[name]; ok {
		panic("crossloom: " + kind + " " + name + " registered twice")
	}
	(*m)[name] = f
}

func RegisterInbound(name string, f InboundFactory) {
	register(&registry.inbounds, "inbound", name, f)
}

func RegisterOutbound(name string, f OutboundFactory) {
	register(&registry.outbounds, "outbound", name, f)
}

func RegisterTransport(name string, f TransportFactories) {
	register(&registry.transports, "transport", name, f)
}

func lookup[T any](m map[string]T, kind, name string) (T, error) {
	registry.RLock()
	defer registry.RUnlock()
	f, ok := m[name]
	if !ok {
		var zero T
		return zero, fmt.Errorf("%s type %q is not built into this binary", kind, name)
	}
	return f, nil
}

func NewInbound(s Spec) (Inbound, error) {
	f, err := lookup(registry.inbounds, "inbound", s.Type)
	if err != nil {
		return nil, err
	}
	return f(s.Settings)
}

func NewOutbound(s Spec) (Outbound, error) {
	f, err := lookup(registry.outbounds, "outbound", s.Type)
	if err != nil {
		return nil, err
	}
	return f(s.Settings)
}

func NewDialer(s Spec) (Dialer, error) {
	f, err := lookup(registry.transports, "transport", s.Type)
	if err != nil {
		return nil, err
	}
	if f.Dialer == nil {
		return nil, fmt.Errorf("transport %q has no client side", s.Type)
	}
	return f.Dialer(s.Settings)
}

func NewListener(s Spec) (Listener, error) {
	f, err := lookup(registry.transports, "transport", s.Type)
	if err != nil {
		return nil, err
	}
	if f.Listener == nil {
		return nil, fmt.Errorf("transport %q has no server side", s.Type)
	}
	return f.Listener(s.Settings)
}

// Modules lists the module types built into the binary, sorted by name.
func Modules() (inbounds, outbounds, transports []string) {
	registry.RLock()
	defer registry.RUnlock()
	return slices.Sorted(maps.Keys(registry.inbounds)),
		slices.Sorted(maps.Keys(registry.outbounds)),
		slices.Sorted(maps.Keys(registry.transports))
}

// DecodeSettings decodes module settings into v, rejecting unknown fields
// and trailing data. Missing settings decode as an empty object.
func DecodeSettings(raw json.RawMessage, v any) error {
	if len(bytes.TrimSpace(raw)) == 0 || bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
		raw = json.RawMessage("{}")
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	d.DisallowUnknownFields()
	if err := d.Decode(v); err != nil {
		return fmt.Errorf("settings: %w", err)
	}
	if _, err := d.Token(); !errors.Is(err, io.EOF) {
		return errors.New("settings: trailing data")
	}
	return nil
}

// Duration is a time.Duration written as a Go duration string ("10s").
type Duration time.Duration

func (d Duration) MarshalText() ([]byte, error) { return []byte(time.Duration(d).String()), nil }

func (d *Duration) UnmarshalText(b []byte) error {
	v, err := time.ParseDuration(string(b))
	if err != nil {
		return err
	}
	if v < 0 {
		return errors.New("duration must not be negative")
	}
	*d = Duration(v)
	return nil
}
