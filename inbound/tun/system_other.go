//go:build !linux && !darwin && !windows

package tun

import "errors"

func checkSystem(*systemSettings) error { return errors.ErrUnsupported }

func configure(string, uint32, *systemSettings) (func() error, error) {
	return nil, errors.ErrUnsupported
}
