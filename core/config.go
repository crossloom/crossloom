package core

import (
	"encoding/json"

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
// connections and statistics.
type User struct {
	Name string `json:"name"`
	Key  string `json:"key"`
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
