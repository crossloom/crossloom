package direct

import (
	"errors"
	"net"
	"strings"
	"syscall"

	"golang.org/x/sys/unix"
)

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
		cerr := raw.Control(func(fd uintptr) {
			if strings.HasSuffix(network, "6") {
				// Also covers IPv4 on a dual-stack socket.
				err = unix.SetsockoptInt(int(fd), unix.IPPROTO_IPV6, unix.IPV6_BOUND_IF, iface.Index)
				return
			}
			err = unix.SetsockoptInt(int(fd), unix.IPPROTO_IP, unix.IP_BOUND_IF, iface.Index)
		})
		return errors.Join(cerr, err)
	}, nil
}
