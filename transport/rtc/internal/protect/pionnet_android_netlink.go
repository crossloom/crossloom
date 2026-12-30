// SPDX-License-Identifier: Apache-2.0

//go:build android

package protect

import (
	"fmt"
	"net"

	"github.com/pion/transport/v4"
)

// enumerates interfaces through net.Interfaces(), which goes over netlink on
// Linux
func loadInterfacesNetlink() ([]*transport.Interface, error) {
	ifs, err := net.Interfaces()
	if err != nil {
		return nil, fmt.Errorf("net interfaces: %w", err)
	}
	out := make([]*transport.Interface, 0, len(ifs))
	for i := range ifs {
		ifc := transport.NewInterface(ifs[i])
		addrs, err := ifs[i].Addrs()
		if err != nil {
			// skip this interface rather than failing the whole enumeration:
			// one unreadable device must not cost us every candidate
			continue
		}
		for _, addr := range addrs {
			ifc.AddAddress(addr)
		}
		out = append(out, ifc)
	}
	return out, nil
}
