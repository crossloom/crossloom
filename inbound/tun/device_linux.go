package tun

import (
	"encoding/binary"
	"fmt"
	"os"
	"syscall"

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
	ifr.SetUint16(unix.IFF_TUN | unix.IFF_NO_PI | unix.IFF_VNET_HDR)
	if err := unix.IoctlIfreq(fd, unix.TUNSETIFF, ifr); err != nil {
		unix.Close(fd)
		return nil, err
	}
	return openFD(fd)
}

// openFD takes over a device opened with IFF_TUN and IFF_NO_PI. With
// IFF_VNET_HDR the device also offloads segmentation and checksums.
func openFD(fd int) (device, error) {
	if err := unix.SetNonblock(fd, true); err != nil {
		return nil, err
	}
	ifr, err := unix.NewIfreq("")
	if err != nil {
		return nil, err
	}
	vnet := unix.IoctlIfreq(fd, unix.TUNGETIFF, ifr) == nil && ifr.Uint16()&unix.IFF_VNET_HDR != 0
	if !vnet {
		return rawDevice{os.NewFile(uintptr(fd), "tun")}, nil
	}
	if err := unix.IoctlSetPointerInt(fd, unix.TUNSETVNETHDRSZ, vnetHdrLen); err != nil {
		return nil, fmt.Errorf("vnet header size: %w", err)
	}
	// UDP segmentation stays off: a datagram is forwarded as it was sent.
	if err := unix.IoctlSetInt(fd, unix.TUNSETOFFLOAD, unix.TUN_F_CSUM|unix.TUN_F_TSO4|unix.TUN_F_TSO6); err != nil {
		return nil, fmt.Errorf("offload: %w", err)
	}
	f := os.NewFile(uintptr(fd), "tun")
	rc, err := f.SyscallConn()
	if err != nil {
		return nil, err
	}
	return &vnetDevice{f: f, rc: rc}, nil
}

type rawDevice struct{ f *os.File }

func (d rawDevice) ReadPacket(buf []byte) (int, error) { return d.f.Read(buf) }
func (d rawDevice) WritePacket(pkt []byte) error {
	_, err := d.f.Write(pkt)
	return err
}
func (d rawDevice) Close() error { return d.f.Close() }

// struct virtio_net_hdr in host byte order precedes every packet of a
// device with IFF_VNET_HDR:
//
//	flags:u8 gso_type:u8 hdr_len:u16 gso_size:u16 csum_start:u16 csum_offset:u16
const (
	vnetHdrLen    = 10
	vnetNeedsCsum = 1 // flags: the transport checksum is left to the receiver
	vnetTCPv4     = 1 // gso_type
	vnetTCPv6     = 4
	// maxParts is how many pieces of a packet go to the system as they
	// are; a packet in more pieces is joined first.
	maxParts = 16
)

// vnetDevice reads and writes one packet per call, like rawDevice, but a
// TCP packet may hold many segments: the system splits what is written
// and does not split what is read. One goroutine reads and one writes.
type vnetDevice struct {
	f    *os.File
	rc   syscall.RawConn
	rhdr [vnetHdrLen]byte
	riov [2][]byte
	whdr [vnetHdrLen]byte
	wiov [][]byte
	flat []byte
}

// ReadPacket ignores the header: a long packet is passed on whole, and
// its checksum is not verified by the stack.
func (d *vnetDevice) ReadPacket(buf []byte) (int, error) {
	d.riov[0], d.riov[1] = d.rhdr[:], buf
	var n int
	var rerr error
	err := d.rc.Read(func(fd uintptr) bool {
		for {
			n, rerr = unix.Readv(int(fd), d.riov[:])
			if rerr != unix.EINTR {
				return rerr != unix.EAGAIN
			}
		}
	})
	if err == nil {
		err = rerr
	}
	if err != nil {
		return 0, err
	}
	if n < vnetHdrLen {
		return 0, nil
	}
	return n - vnetHdrLen, nil
}

func (d *vnetDevice) WritePacket(pkt []byte) error {
	d.whdr = [vnetHdrLen]byte{}
	d.wiov = append(d.wiov[:0], d.whdr[:], pkt)
	return d.write()
}

func (d *vnetDevice) WriteOffload(parts [][]byte, o offload) error {
	d.whdr = [vnetHdrLen]byte{0: vnetNeedsCsum}
	binary.NativeEndian.PutUint16(d.whdr[2:], o.headers)
	binary.NativeEndian.PutUint16(d.whdr[6:], o.csumStart)
	binary.NativeEndian.PutUint16(d.whdr[8:], o.csumOffset)
	if o.mss > 0 {
		d.whdr[1] = vnetTCPv4
		if o.ipv6 {
			d.whdr[1] = vnetTCPv6
		}
		binary.NativeEndian.PutUint16(d.whdr[4:], o.mss)
	}
	d.wiov = append(d.wiov[:0], d.whdr[:])
	if len(parts) > maxParts {
		d.flat = d.flat[:0]
		for _, p := range parts {
			d.flat = append(d.flat, p...)
		}
		d.wiov = append(d.wiov, d.flat)
	} else {
		d.wiov = append(d.wiov, parts...)
	}
	return d.write()
}

func (d *vnetDevice) write() error {
	var werr error
	err := d.rc.Write(func(fd uintptr) bool {
		for {
			_, werr = unix.Writev(int(fd), d.wiov)
			if werr != unix.EINTR {
				return werr != unix.EAGAIN
			}
		}
	})
	clear(d.wiov)
	if err == nil {
		err = werr
	}
	return err
}

func (d *vnetDevice) Close() error { return d.f.Close() }
