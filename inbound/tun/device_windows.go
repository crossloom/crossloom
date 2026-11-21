package tun

import (
	"errors"
	"fmt"
	"net"
	"sync"
	"unsafe"

	"golang.org/x/sys/windows"
)

const (
	canCreate = true
	canOpenFD = false
	// ringCapacity is the size of each Wintun ring buffer.
	ringCapacity = 8 << 20
)

var (
	wintun            = windows.NewLazyDLL("wintun.dll")
	procCreateAdapter = wintun.NewProc("WintunCreateAdapter")
	procCloseAdapter  = wintun.NewProc("WintunCloseAdapter")
	procStartSession  = wintun.NewProc("WintunStartSession")
	procEndSession    = wintun.NewProc("WintunEndSession")
	procReadWaitEvent = wintun.NewProc("WintunGetReadWaitEvent")
	procReceivePacket = wintun.NewProc("WintunReceivePacket")
	procReleasePacket = wintun.NewProc("WintunReleaseReceivePacket")
	procAllocateSend  = wintun.NewProc("WintunAllocateSendPacket")
	procSendPacket    = wintun.NewProc("WintunSendPacket")
)

func openFD(int) (device, error) { return nil, errors.ErrUnsupported }

// create makes a Wintun adapter with the given name. wintun.dll must be
// next to the binary or on the DLL search path.
func create(name string, _ uint32) (device, string, error) {
	if err := wintun.Load(); err != nil {
		return nil, "", fmt.Errorf("load wintun.dll: %w", err)
	}
	n, err := windows.UTF16PtrFromString(name)
	if err != nil {
		return nil, "", err
	}
	kind, _ := windows.UTF16PtrFromString("crossloom")
	adapter, _, err := procCreateAdapter.Call(uintptr(unsafe.Pointer(n)), uintptr(unsafe.Pointer(kind)), 0)
	if adapter == 0 {
		return nil, "", fmt.Errorf("WintunCreateAdapter: %w", err)
	}
	session, _, err := procStartSession.Call(adapter, ringCapacity)
	if session == 0 {
		procCloseAdapter.Call(adapter)
		return nil, "", fmt.Errorf("WintunStartSession: %w", err)
	}
	evt, _, _ := procReadWaitEvent.Call(session)
	closed, err := windows.CreateEvent(nil, 1, 0, nil)
	if err != nil {
		procEndSession.Call(session)
		procCloseAdapter.Call(adapter)
		return nil, "", err
	}
	return &wintunDevice{adapter: adapter, session: session, readEvt: windows.Handle(evt), closedEvt: closed}, name, nil
}

type wintunDevice struct {
	adapter, session   uintptr
	readEvt, closedEvt windows.Handle

	mu     sync.RWMutex
	closed bool
}

func (d *wintunDevice) ReadPacket(buf []byte) (int, error) {
	for {
		d.mu.RLock()
		if d.closed {
			d.mu.RUnlock()
			return 0, net.ErrClosed
		}
		var size uint32
		ptr, _, err := procReceivePacket.Call(d.session, uintptr(unsafe.Pointer(&size)))
		if ptr != 0 {
			n := copy(buf, unsafe.Slice(bytesAt(ptr), size))
			procReleasePacket.Call(d.session, ptr)
			d.mu.RUnlock()
			return n, nil
		}
		d.mu.RUnlock()
		if !errors.Is(err, windows.ERROR_NO_MORE_ITEMS) {
			return 0, err
		}
		if _, err := windows.WaitForMultipleObjects([]windows.Handle{d.readEvt, d.closedEvt}, false, windows.INFINITE); err != nil {
			return 0, err
		}
	}
}

func (d *wintunDevice) WritePacket(pkt []byte) error {
	d.mu.RLock()
	defer d.mu.RUnlock()
	if d.closed {
		return net.ErrClosed
	}
	ptr, _, err := procAllocateSend.Call(d.session, uintptr(len(pkt)))
	if ptr == 0 {
		return err
	}
	copy(unsafe.Slice(bytesAt(ptr), len(pkt)), pkt)
	procSendPacket.Call(d.session, ptr)
	return nil
}

func (d *wintunDevice) Close() error {
	windows.SetEvent(d.closedEvt)
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed {
		return nil
	}
	d.closed = true
	procEndSession.Call(d.session)
	procCloseAdapter.Call(d.adapter)
	return windows.CloseHandle(d.closedEvt)
}

// bytesAt turns memory owned by wintun.dll into a pointer. The memory is
// outside the Go heap and stays valid until it is released or sent.
func bytesAt(p uintptr) *byte { return (*byte)(*(*unsafe.Pointer)(unsafe.Pointer(&p))) }
