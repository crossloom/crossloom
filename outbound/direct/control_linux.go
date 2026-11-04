package direct

import (
	"errors"
	"syscall"

	"golang.org/x/sys/unix"
)

func socketControl(s settings) (func(string, string, syscall.RawConn) error, error) {
	if len(s.Interface) >= unix.IFNAMSIZ {
		return nil, errors.New("direct: interface name too long")
	}
	if s.Interface == "" && s.Mark == 0 {
		return nil, nil
	}
	return func(_, _ string, raw syscall.RawConn) error {
		var err error
		cerr := raw.Control(func(fd uintptr) {
			if s.Interface != "" {
				if err = unix.BindToDevice(int(fd), s.Interface); err != nil {
					return
				}
			}
			if s.Mark != 0 {
				err = unix.SetsockoptInt(int(fd), unix.SOL_SOCKET, unix.SO_MARK, int(s.Mark))
			}
		})
		return errors.Join(cerr, err)
	}, nil
}
