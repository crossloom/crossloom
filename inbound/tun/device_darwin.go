package tun

import (
	"encoding/binary"
	"errors"
	"os"
	"sync"

	"golang.org/x/sys/unix"
)

const canCreate = false

func create(string) (device, error) { return nil, errors.ErrUnsupported }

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
