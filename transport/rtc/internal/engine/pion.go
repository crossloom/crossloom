package engine

import (
	"fmt"
	"net/netip"
	"runtime"

	"github.com/pion/ice/v4"
	"github.com/pion/logging"
	"github.com/pion/webrtc/v4"

	"github.com/crossloom/crossloom/transport/rtc/internal/protect"
)

type PionSettingsOptions struct {
	Resolver         protect.Lookup
	LoggerFactory    logging.LoggerFactory
	IPv4Only         bool
	ProxyDialer      bool
	DisableMulticast bool
	// selects a fixed ClientHello profile for this session; empty or "off"
	// keeps the stock Pion handshake
	DTLSProfile DTLSProfile
	// when valid, is ice.local_ip, the address ICE gathers on
	LocalIP netip.Addr
	// when set, is ice.ports, the range ICE takes the local ports of
	// its host and server reflexive candidates from
	UDPPorts PortRange
}

// applies shared network settings to a pion SettingEngine
type PionSettings func(*webrtc.SettingEngine)

// reports whether pion settings built with resolver gather through the
// protected net
func UsesProtectedNet(resolver protect.Lookup) bool {
	return protect.HasProtector() || resolver != nil || runtime.GOOS == "android"
}

func NewPionSettings(opts PionSettingsOptions) (PionSettings, error) {
	if err := ValidateDTLSProfile(opts.DTLSProfile); err != nil {
		return nil, err
	}
	var protectedNet *protect.ProtectedNet
	if UsesProtectedNet(opts.Resolver) {
		var err error
		protectedNet, err = protect.NewProtectedNet(opts.Resolver)
		if err != nil {
			return nil, fmt.Errorf("protected net: %w", err)
		}
	}
	return networkSettings(opts, protectedNet), nil
}

// the settings hook: what every engine's connections need against late repairs,
// the options asked for, the DTLS profile
func networkSettings(opts PionSettingsOptions, protectedNet *protect.ProtectedNet) func(*webrtc.SettingEngine) {
	return func(settings *webrtc.SettingEngine) {
		settings.SetSRTPReplayProtectionWindow(srtpReplayWindow)
		if opts.LoggerFactory != nil {
			settings.LoggerFactory = opts.LoggerFactory
		}
		if opts.IPv4Only {
			settings.SetNetworkTypes([]webrtc.NetworkType{webrtc.NetworkTypeUDP4})
		}
		if filter := iceIPFilter(opts); filter != nil {
			settings.SetIPFilter(filter)
		}
		applyUDPPorts(settings, opts.UDPPorts)
		applyDTLS(settings, opts.DTLSProfile)
		if protectedNet == nil {
			return
		}
		settings.SetNet(protectedNet)
		if opts.ProxyDialer {
			settings.SetICEProxyDialer(protect.NewProxyDialer(opts.Resolver))
		}
		if opts.DisableMulticast {
			settings.SetICEMulticastDNSMode(ice.MulticastDNSModeDisabled)
		}
	}
}

// installs a profile whose validation already succeeded; a failure here is a
// programmer error, not a dial
func applyDTLS(settings *webrtc.SettingEngine, profile DTLSProfile) {
	if err := ApplyDTLSProfile(settings, profile); err != nil {
		panic(err)
	}
}
