package core

import (
	"encoding/json"
	"time"

	"github.com/crossloom/crossloom/pkg/crossloom"
)

// everything the core runs; the config file and the api use the same shape
type State struct {
	Users     []User   `json:"users"`
	Inbounds  []Module `json:"inbounds"`
	Outbounds []Module `json:"outbounds"`
	Routes    []Rule   `json:"routes"`
}

// limits are off when absent or zero
type User struct {
	Name string `json:"name"`
	Key  string `json:"key"`
	// bytes per second, shared by all the user's connections. up is toward
	// the destination
	UpRate   uint64 `json:"up_rate,omitempty"`
	DownRate uint64 `json:"down_rate,omitempty"`
	// cap on Used, both directions together
	Quota uint64 `json:"quota,omitempty"`
	// ends the user's connections and refuses new ones from then on
	Expires        time.Time `json:"expires,omitzero"`
	MaxConnections int       `json:"max_connections,omitempty"`
}

type Module struct {
	Tag      string          `json:"tag"`
	Type     string          `json:"type"`
	Settings json.RawMessage `json:"settings,omitempty"`
}

func (m Module) spec() crossloom.Spec { return crossloom.Spec{Type: m.Type, Settings: m.Settings} }

// all present conditions must match; inside a list any entry may. no
// conditions matches everything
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
