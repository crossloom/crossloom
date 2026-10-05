//go:build !linux && !darwin

package tun

import "errors"

const canCreate = false

func create(string) (device, error) { return nil, errors.ErrUnsupported }

func openFD(int) (device, error) {
	return nil, errors.New("not supported on this system")
}
