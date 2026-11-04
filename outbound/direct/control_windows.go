package direct

import (
	"encoding/binary"
	"errors"
	"net"
	"strings"
	"syscall"

	"golang.org/x/sys/windows"
)

const unicastIf = 31 // IP_UNICAST_IF and IPV6_UNICAST_IF

func socketControl(s settings) (func(string, string, syscall.RawConn) error, error) {
	if s.Mark != 0 {
		return nil, errors.New("direct: mark is only supported on Linux")
	}
	if s.Interface == "" {
		return nil, nil
	}
	return func(network, _ string, raw syscall.RawConn) error {
		iface, err := net.InterfaceByName(s.Interface)
		if err != nil {
			return err
		}
		// IP_UNICAST_IF wants the index in network byte order
		var be [4]byte
		binary.BigEndian.PutUint32(be[:], uint32(iface.Index))
		v4 := int(binary.NativeEndian.Uint32(be[:]))
		cerr := raw.Control(func(fd uintptr) {
			h := windows.Handle(fd)
			if strings.HasSuffix(network, "6") {
				if err = windows.SetsockoptInt(h, windows.IPPROTO_IPV6, unicastIf, iface.Index); err != nil {
					return
				}
				// a dual-stack socket sends ipv4 too; a
				// v6-only one rejects the option, which is
				// fine
				_ = windows.SetsockoptInt(h, windows.IPPROTO_IP, unicastIf, v4)
				return
			}
			err = windows.SetsockoptInt(h, windows.IPPROTO_IP, unicastIf, v4)
		})
		return errors.Join(cerr, err)
	}, nil
}
