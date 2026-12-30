package engine

import (
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/pion/webrtc/v4"
)

const (
	// the ports below it belong to services
	lowestICEPort = 1024
	// the narrowest range
	leastICEPorts = 100
)

var ErrICEUDPPorts = errors.New("ice.ports must be a range LOW-HIGH of at least 100 ports from 1024 to 65535")

// a range of local ports, both ends in it
type PortRange struct {
	Low, High uint16
}

func ParseICEUDPPorts(value string) (PortRange, error) {
	if value == "" {
		return PortRange{}, nil
	}
	refused := fmt.Errorf("%w: %q", ErrICEUDPPorts, value)
	first, last, isRange := strings.Cut(value, "-")
	if !isRange {
		return PortRange{}, refused
	}
	low, lowErr := strconv.ParseUint(first, 10, 16)
	high, highErr := strconv.ParseUint(last, 10, 16)
	if lowErr != nil || highErr != nil || low < lowestICEPort || high < low+leastICEPorts-1 {
		return PortRange{}, refused
	}
	return PortRange{Low: uint16(low), High: uint16(high)}, nil
}

// has ICE take the ports of its host and server reflexive candidates from ports
func applyUDPPorts(settings *webrtc.SettingEngine, ports PortRange) {
	if ports == (PortRange{}) {
		return
	}
	if err := settings.SetEphemeralUDPPortRange(ports.Low, ports.High); err != nil {
		panic(err)
	}
}
