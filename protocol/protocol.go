// Package protocol implements the crossloom wire format.
//
// Every connection is one stream and carries everything needed to handle
// it; nothing is shared between streams.
//
//	request  = version:u8 key-length:u8 key command:u8 address
//	response = status:u8
//	address  = type:u8 [ip | length:u8 domain] [port:u16]
//
// After a TCP request both directions carry raw bytes. After a UDP request
// both directions carry frames:
//
//	frame = length:u16 address payload   (length covers address and payload)
//
// Integers are big-endian.
package protocol

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/netip"
	"os"
	"syscall"

	"github.com/crossloom/crossloom/pkg/crossloom"
)

const Version = 1

// Commands.
const (
	CommandTCP = 1
	CommandUDP = 2
)

// Address types. AddrNone has no address and no port bytes.
const (
	AddrNone   = 0
	AddrIPv4   = 1
	AddrDomain = 3
	AddrIPv6   = 4
)

// Statuses.
const (
	StatusOK           = 0
	StatusUnauthorized = 1
	StatusRejected     = 2
	StatusRefused      = 3
	StatusNetwork      = 4
	StatusHost         = 5
	StatusTimeout      = 6
	StatusFailure      = 7
)

var ErrMalformed = errors.New("protocol: malformed message")

// AppendAddr appends the encoding of a. The zero Addr encodes as AddrNone.
func AppendAddr(b []byte, a crossloom.Addr) ([]byte, error) {
	switch {
	case a == crossloom.Addr{}:
		return append(b, AddrNone), nil
	case !a.IsValid():
		return nil, fmt.Errorf("%w: address %v", ErrMalformed, a)
	case a.IP.Is4():
		b = append(b, AddrIPv4)
		b = append(b, a.IP.AsSlice()...)
	case a.IP.IsValid():
		if a.IP.Zone() != "" {
			return nil, fmt.Errorf("%w: zoned address", ErrMalformed)
		}
		b = append(b, AddrIPv6)
		b = append(b, a.IP.AsSlice()...)
	default:
		if len(a.Domain) > 255 {
			return nil, fmt.Errorf("%w: domain longer than 255 bytes", ErrMalformed)
		}
		b = append(b, AddrDomain, byte(len(a.Domain)))
		b = append(b, a.Domain...)
	}
	return binary.BigEndian.AppendUint16(b, a.Port), nil
}

// ReadAddr reads one address from r.
func ReadAddr(r io.Reader) (crossloom.Addr, error) {
	var t [1]byte
	if _, err := io.ReadFull(r, t[:]); err != nil {
		return crossloom.Addr{}, err
	}
	typ := t[0]
	var n int
	switch typ {
	case AddrNone:
		return crossloom.Addr{}, nil
	case AddrIPv4:
		n = 4
	case AddrIPv6:
		n = 16
	case AddrDomain:
		if _, err := io.ReadFull(r, t[:]); err != nil {
			return crossloom.Addr{}, unexpected(err)
		}
		n = int(t[0])
		if n == 0 {
			return crossloom.Addr{}, fmt.Errorf("%w: empty domain", ErrMalformed)
		}
	default:
		return crossloom.Addr{}, fmt.Errorf("%w: address type %d", ErrMalformed, typ)
	}
	b := make([]byte, n+2)
	if _, err := io.ReadFull(r, b); err != nil {
		return crossloom.Addr{}, unexpected(err)
	}
	return decodeAddr(typ, b)
}

// ParseAddr decodes one address from the start of b and returns the rest.
func ParseAddr(b []byte) (crossloom.Addr, []byte, error) {
	if len(b) == 0 {
		return crossloom.Addr{}, nil, fmt.Errorf("%w: missing address", ErrMalformed)
	}
	typ, b := b[0], b[1:]
	var n int
	switch typ {
	case AddrNone:
		return crossloom.Addr{}, b, nil
	case AddrIPv4:
		n = 4
	case AddrIPv6:
		n = 16
	case AddrDomain:
		if len(b) == 0 || b[0] == 0 {
			return crossloom.Addr{}, nil, fmt.Errorf("%w: missing domain", ErrMalformed)
		}
		n, b = int(b[0]), b[1:]
	default:
		return crossloom.Addr{}, nil, fmt.Errorf("%w: address type %d", ErrMalformed, typ)
	}
	if len(b) < n+2 {
		return crossloom.Addr{}, nil, fmt.Errorf("%w: short address", ErrMalformed)
	}
	a, err := decodeAddr(typ, b[:n+2])
	return a, b[n+2:], err
}

func decodeAddr(typ byte, b []byte) (crossloom.Addr, error) {
	host, port := b[:len(b)-2], binary.BigEndian.Uint16(b[len(b)-2:])
	if port == 0 {
		return crossloom.Addr{}, fmt.Errorf("%w: port 0", ErrMalformed)
	}
	a := crossloom.Addr{Port: port}
	switch typ {
	case AddrDomain:
		a.Domain = string(host)
	case AddrIPv4, AddrIPv6:
		ip, ok := netip.AddrFromSlice(host)
		if !ok {
			return crossloom.Addr{}, fmt.Errorf("%w: bad IP", ErrMalformed)
		}
		a.IP = ip.Unmap()
	default:
		return crossloom.Addr{}, fmt.Errorf("%w: address type %d", ErrMalformed, typ)
	}
	return a, nil
}

// Request is the first message of a stream.
type Request struct {
	Key     string
	Command byte
	Addr    crossloom.Addr
}

func (q Request) Append(b []byte) ([]byte, error) {
	if len(q.Key) == 0 || len(q.Key) > 255 {
		return nil, fmt.Errorf("%w: key must be 1 to 255 bytes", ErrMalformed)
	}
	switch q.Command {
	case CommandTCP:
		if !q.Addr.IsValid() {
			return nil, fmt.Errorf("%w: TCP request needs an address", ErrMalformed)
		}
	case CommandUDP:
		if q.Addr != (crossloom.Addr{}) {
			return nil, fmt.Errorf("%w: UDP request has no address", ErrMalformed)
		}
	default:
		return nil, fmt.Errorf("%w: command %d", ErrMalformed, q.Command)
	}
	b = append(b, Version, byte(len(q.Key)))
	b = append(b, q.Key...)
	b = append(b, q.Command)
	return AppendAddr(b, q.Addr)
}

// ReadRequest reads a request without reading past it.
func ReadRequest(r io.Reader) (Request, error) {
	var h [2]byte
	if _, err := io.ReadFull(r, h[:]); err != nil {
		return Request{}, err
	}
	if h[0] != Version {
		return Request{}, fmt.Errorf("%w: version %d", ErrMalformed, h[0])
	}
	if h[1] == 0 {
		return Request{}, fmt.Errorf("%w: empty key", ErrMalformed)
	}
	key := make([]byte, int(h[1])+1)
	if _, err := io.ReadFull(r, key); err != nil {
		return Request{}, unexpected(err)
	}
	q := Request{Key: string(key[:len(key)-1]), Command: key[len(key)-1]}
	var err error
	if q.Addr, err = ReadAddr(r); err != nil {
		return Request{}, unexpected(err)
	}
	switch {
	case q.Command == CommandTCP && q.Addr == (crossloom.Addr{}):
		return Request{}, fmt.Errorf("%w: TCP request without address", ErrMalformed)
	case q.Command == CommandUDP && q.Addr != (crossloom.Addr{}):
		return Request{}, fmt.Errorf("%w: UDP request with address", ErrMalformed)
	case q.Command != CommandTCP && q.Command != CommandUDP:
		return Request{}, fmt.Errorf("%w: command %d", ErrMalformed, q.Command)
	}
	return q, nil
}

// MaxFrame is the largest UDP frame body.
const MaxFrame = 65535

// AppendFrame appends a UDP frame.
func AppendFrame(b []byte, a crossloom.Addr, payload []byte) ([]byte, error) {
	if !a.IsValid() {
		return nil, fmt.Errorf("%w: frame address %v", ErrMalformed, a)
	}
	start := len(b)
	b, err := AppendAddr(append(b, 0, 0), a)
	if err != nil {
		return nil, err
	}
	n := len(b) - start - 2 + len(payload)
	if n > MaxFrame {
		return nil, fmt.Errorf("%w: frame of %d bytes", ErrMalformed, n)
	}
	binary.BigEndian.PutUint16(b[start:], uint16(n))
	return append(b, payload...), nil
}

// ReadFrame reads one UDP frame into buf, which must hold MaxFrame bytes,
// and returns the address and the payload, which aliases buf.
func ReadFrame(r io.Reader, buf []byte) (crossloom.Addr, []byte, error) {
	var h [2]byte
	if _, err := io.ReadFull(r, h[:]); err != nil {
		return crossloom.Addr{}, nil, err
	}
	n := int(binary.BigEndian.Uint16(h[:]))
	if n > len(buf) {
		return crossloom.Addr{}, nil, io.ErrShortBuffer
	}
	if _, err := io.ReadFull(r, buf[:n]); err != nil {
		return crossloom.Addr{}, nil, unexpected(err)
	}
	a, payload, err := ParseAddr(buf[:n])
	if err == nil && !a.IsValid() {
		err = fmt.Errorf("%w: frame without address", ErrMalformed)
	}
	return a, payload, err
}

func unexpected(err error) error {
	if err == io.EOF {
		return io.ErrUnexpectedEOF
	}
	return err
}

// StatusOf maps the result of opening a connection to a status.
func StatusOf(err error) byte {
	var ne net.Error
	var dns *net.DNSError
	switch {
	case err == nil:
		return StatusOK
	case errors.Is(err, crossloom.ErrUnauthorized):
		return StatusUnauthorized
	case errors.Is(err, crossloom.ErrNoRoute), errors.Is(err, crossloom.ErrRejected):
		return StatusRejected
	case errors.Is(err, syscall.ECONNREFUSED):
		return StatusRefused
	case errors.Is(err, syscall.ENETUNREACH):
		return StatusNetwork
	case errors.Is(err, syscall.EHOSTUNREACH), errors.As(err, &dns) && dns.IsNotFound:
		return StatusHost
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, os.ErrDeadlineExceeded),
		errors.As(err, &ne) && ne.Timeout():
		return StatusTimeout
	}
	return StatusFailure
}

// StatusError is a nonzero status received from the peer. It matches the
// errors StatusOf maps to it, so errors.Is works across a hop.
type StatusError byte

func (e StatusError) Error() string {
	switch e {
	case StatusUnauthorized:
		return "remote: unauthorized"
	case StatusRejected:
		return "remote: rejected"
	case StatusRefused:
		return "remote: connection refused"
	case StatusNetwork:
		return "remote: network unreachable"
	case StatusHost:
		return "remote: host unreachable"
	case StatusTimeout:
		return "remote: timeout"
	}
	return fmt.Sprintf("remote: failure (status %d)", byte(e))
}

func (e StatusError) Is(target error) bool {
	switch e {
	case StatusUnauthorized:
		return target == crossloom.ErrUnauthorized
	case StatusRejected:
		return target == crossloom.ErrRejected
	case StatusRefused:
		return target == syscall.ECONNREFUSED
	case StatusNetwork:
		return target == syscall.ENETUNREACH
	case StatusHost:
		return target == syscall.EHOSTUNREACH
	case StatusTimeout:
		return target == context.DeadlineExceeded
	}
	return false
}

// ReadStatus reads a status and returns nil for StatusOK.
func ReadStatus(r io.Reader) error {
	var s [1]byte
	if _, err := io.ReadFull(r, s[:]); err != nil {
		return unexpected(err)
	}
	if s[0] != StatusOK {
		return StatusError(s[0])
	}
	return nil
}
