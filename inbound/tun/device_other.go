//go:build !linux && !darwin && !windows

package tun

import "errors"

const (
	canCreate = false
	canOpenFD = false
)

func create(string, uint32) (device, string, error) { return nil, "", errors.ErrUnsupported }

func openFD(int) (device, error) { return nil, errors.ErrUnsupported }
