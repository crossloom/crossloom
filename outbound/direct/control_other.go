//go:build !linux && !darwin && !windows

package direct

import (
	"errors"
	"syscall"
)

func socketControl(s settings) (func(string, string, syscall.RawConn) error, error) {
	if s.Interface != "" || s.Mark != 0 {
		return nil, errors.New("direct: interface and mark are not supported on this system")
	}
	return nil, nil
}
