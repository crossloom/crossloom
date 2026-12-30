package tunnelcore

import (
	"net/netip"

	"github.com/crossloom/crossloom/transport/rtc/internal/auth"
	"github.com/crossloom/crossloom/transport/rtc/internal/engine"
	"github.com/crossloom/crossloom/transport/rtc/internal/names"
	"github.com/crossloom/crossloom/transport/rtc/internal/protect"
	"github.com/crossloom/crossloom/transport/rtc/internal/transport"
)

// contains transport fields shared by server and client roles
type LinkConfig struct {
	Provider      string
	RoomURL       string
	Engine        string
	URL           string
	Token         string
	ProviderToken string
	HostPair      auth.HostPair
	GuestFile     string
	ChannelID     string
	DNSServer     string
	DTLSProfile   engine.DTLSProfile
	ICELocalIP    netip.Addr
	ICEUDPPorts   engine.PortRange
	Options       transport.Options
	Traffic       transport.TrafficConfig
	Resolver      protect.Lookup // nil makes one of DNSServer
}

// contains transport fields that differ by tunnel role
type LinkRoleConfig struct {
	DeviceID            string
	OnData              func([]byte)
	OnPeerData          func(string, []byte)
	OnDatagram          func([]byte)
	OnPeerDatagram      func(string, []byte)
	RequireTargetedPeer bool
	// the ICE mode this side asks for where a room link carries no hint
	// (roomhint): the client side TCP, a server nothing
	DefaultICE string
}

func BuildTransportConfig(base LinkConfig, role LinkRoleConfig) transport.Config {
	return transport.Config{
		Provider:            base.Provider,
		RoomURL:             base.RoomURL,
		Engine:              base.Engine,
		URL:                 base.URL,
		Token:               base.Token,
		ProviderToken:       base.ProviderToken,
		HostPair:            base.HostPair,
		GuestFile:           base.GuestFile,
		ChannelID:           base.ChannelID,
		DeviceID:            role.DeviceID,
		Name:                names.Generate(),
		OnData:              role.OnData,
		OnPeerData:          role.OnPeerData,
		OnDatagram:          role.OnDatagram,
		OnPeerDatagram:      role.OnPeerDatagram,
		DNSServer:           base.DNSServer,
		DTLSProfile:         base.DTLSProfile,
		ICELocalIP:          base.ICELocalIP,
		ICEUDPPorts:         base.ICEUDPPorts,
		Resolver:            Resolver(base.Resolver, base.DNSServer),
		RequireTargetedPeer: role.RequireTargetedPeer,
		DefaultICE:          role.DefaultICE,
		Options:             base.Options,
		Traffic:             base.Traffic,
	}
}
