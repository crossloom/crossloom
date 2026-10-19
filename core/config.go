package core

import (
	"encoding/json"
	"time"

	"github.com/crossloom/crossloom/pkg/crossloom"
)

// State is everything the core runs: the same shape is read from the
// configuration file and returned by the API.
type State struct {
	Users     []User   `json:"users"`
	Inbounds  []Module `json:"inbounds"`
	Outbounds []Module `json:"outbounds"`
	Routes    []Rule   `json:"routes"`
}

// User maps a key presented by a client to a name used in routing,
// connections and statistics. Every limit is off when absent or zero.
type User struct {
	Name string `json:"name"`
	Key  string `json:"key"`
	// UpRate and DownRate cap the user's throughput in bytes per second,
	// shared by all of the user's connections. Up flows toward the
	// destination.
	UpRate   uint64 `json:"up_rate,omitempty"`
	DownRate uint64 `json:"down_rate,omitempty"`
	// Quota caps the bytes counted in Used, both directions together.
	Quota uint64 `json:"quota,omitempty"`
	// Expires ends the user's connections and refuses new ones from then on.
	Expires time.Time `json:"expires,omitzero"`
	// MaxConnections caps the user's simultaneous connections.
	MaxConnections int `json:"max_connections,omitempty"`
}

// Module is an inbound or outbound instance.
type Module struct {
	Tag      string          `json:"tag"`
	Type     string          `json:"type"`
	Settings json.RawMessage `json:"settings,omitempty"`
}

func (m Module) spec() crossloom.Spec { return crossloom.Spec{Type: m.Type, Settings: m.Settings} }

// Rule sends matching connections to Outbound. All present conditions must
// match; within a list, any entry may match. A rule with no conditions
// matches everything.
type Rule struct {
	Inbound      []string `json:"inbound,omitempty"`
	Network      string   `json:"network,omitempty"`
	User         []string `json:"user,omitempty"`
	Domain       []string `json:"domain,omitempty"`
	DomainSuffix []string `json:"domain_suffix,omitempty"`
	CIDR         []string `json:"cidr,omitempty"`
	Port         []string `json:"port,omitempty"`
	Outbound     string   `json:"outbound"`
}
