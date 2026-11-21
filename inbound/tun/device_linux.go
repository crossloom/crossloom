package tun

import (
	"os"

	"golang.org/x/sys/unix"
)

const (
	canCreate = true
	canOpenFD = true
)

// create opens /dev/net/tun and attaches to the named device, creating it
// if it does not exist.
func create(name string, _ uint32) (device, string, error) {
	dev, err := attach(name)
	return dev, name, err
}

func attach(name string) (device, error) {
	fd, err := unix.Open("/dev/net/tun", unix.O_RDWR|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, err
	}
	ifr, err := unix.NewIfreq(name)
	if err != nil {
		unix.Close(fd)
		return nil, err
	}
	ifr.SetUint16(unix.IFF_TUN | unix.IFF_NO_PI)
	if err := unix.IoctlIfreq(fd, unix.TUNSETIFF, ifr); err != nil {
		unix.Close(fd)
		return nil, err
	}
	return openFD(fd)
}

// openFD takes over a device opened with IFF_TUN and IFF_NO_PI.
func openFD(fd int) (device, error) {
	if err := unix.SetNonblock(fd, true); err != nil {
		return nil, err
	}
	return rawDevice{os.NewFile(uintptr(fd), "tun")}, nil
}

type rawDevice struct{ f *os.File }

func (d rawDevice) ReadPacket(buf []byte) (int, error) { return d.f.Read(buf) }
func (d rawDevice) WritePacket(pkt []byte) error {
	_, err := d.f.Write(pkt)
	return err
}
func (d rawDevice) Close() error { return d.f.Close() }
