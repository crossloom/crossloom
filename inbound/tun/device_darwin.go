package tun

import (
	"encoding/binary"
	"errors"
	"os"
	"strconv"
	"strings"
	"sync"

	"golang.org/x/sys/unix"
)

const (
	canCreate = true
	canOpenFD = true
)

// create opens a utun device. name is "utun" for the next free unit or
// "utunN" for unit N.
func create(name string, _ uint32) (device, string, error) {
	unit := uint32(0)
	if name != "utun" {
		n, err := strconv.ParseUint(strings.TrimPrefix(name, "utun"), 10, 31)
		if err != nil || !strings.HasPrefix(name, "utun") {
			return nil, "", errors.New(`name must be "utun" or "utunN" on macOS`)
		}
		unit = uint32(n) + 1
	}
	fd, err := unix.Socket(unix.AF_SYSTEM, unix.SOCK_DGRAM, 2 /* SYSPROTO_CONTROL */)
	if err != nil {
		return nil, "", err
	}
	info := &unix.CtlInfo{}
	copy(info.Name[:], "com.apple.net.utun_control")
	if err := unix.IoctlCtlInfo(fd, info); err != nil {
		unix.Close(fd)
		return nil, "", err
	}
	if err := unix.Connect(fd, &unix.SockaddrCtl{ID: info.Id, Unit: unit}); err != nil {
		unix.Close(fd)
		return nil, "", err
	}
	ifname, err := unix.GetsockoptString(fd, 2 /* SYSPROTO_CONTROL */, 2 /* UTUN_OPT_IFNAME */)
	if err != nil {
		unix.Close(fd)
		return nil, "", err
	}
	dev, err := openFD(fd)
	if err != nil {
		unix.Close(fd)
		return nil, "", err
	}
	return dev, ifname, nil
}

// openFD takes over a utun descriptor. utun prefixes every packet with a
// 4-byte address family.
func openFD(fd int) (device, error) {
	if err := unix.SetNonblock(fd, true); err != nil {
		return nil, err
	}
	return &utun{f: os.NewFile(uintptr(fd), "utun")}, nil
}

type utun struct {
	f    *os.File
	rbuf []byte
	mu   sync.Mutex
	wbuf []byte
}

func (d *utun) ReadPacket(buf []byte) (int, error) {
	if len(d.rbuf) < len(buf)+4 {
		d.rbuf = make([]byte, len(buf)+4)
	}
	for {
		n, err := d.f.Read(d.rbuf)
		if err != nil {
			return 0, err
		}
		if n > 4 {
			return copy(buf, d.rbuf[4:n]), nil
		}
	}
}

func (d *utun) WritePacket(pkt []byte) error {
	if len(pkt) == 0 {
		return nil
	}
	af := uint32(unix.AF_INET)
	if pkt[0]>>4 == 6 {
		af = unix.AF_INET6
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	d.wbuf = binary.BigEndian.AppendUint32(d.wbuf[:0], af)
	d.wbuf = append(d.wbuf, pkt...)
	_, err := d.f.Write(d.wbuf)
	return err
}

func (d *utun) Close() error { return d.f.Close() }
