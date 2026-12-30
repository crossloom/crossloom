// package pb reads and writes the protobuf wire format by field number
package pb

import (
	"encoding/binary"
	"errors"
)

var errFormat = errors.New("protobuf: bad format")

const (
	varint  = 0
	fixed64 = 1
	length  = 2
	fixed32 = 5
)

func tag(b []byte, field, kind int) []byte {
	return binary.AppendUvarint(b, uint64(field)<<3|uint64(kind))
}

// uint, Bool, Bytes and String leave out the zero value, as proto3 does

func Uint(b []byte, field int, v uint64) []byte {
	if v == 0 {
		return b
	}
	return binary.AppendUvarint(tag(b, field, varint), v)
}

func Bool(b []byte, field int, v bool) []byte {
	if !v {
		return b
	}
	return Uint(b, field, 1)
}

func Bytes[T []byte | string](b []byte, field int, v T) []byte {
	if len(v) == 0 {
		return b
	}
	return Message(b, field, v)
}

func Strings(b []byte, field int, v []string) []byte {
	for _, s := range v {
		b = Message(b, field, s)
	}
	return b
}

func Message[T []byte | string](b []byte, field int, v T) []byte {
	b = binary.AppendUvarint(tag(b, field, length), uint64(len(v)))
	return append(b, v...)
}

// calls f with every field: a number in n, or bytes, strings and messages in p,
// which is a part of b
func Each(b []byte, f func(field int, n uint64, p []byte) error) error {
	for len(b) > 0 {
		t, k := binary.Uvarint(b)
		if k <= 0 || t>>3 == 0 || t>>3 > 1<<29 {
			return errFormat
		}
		b = b[k:]
		var n uint64
		var p []byte
		switch t & 7 {
		case varint:
			if n, k = binary.Uvarint(b); k <= 0 {
				return errFormat
			}
			b = b[k:]
		case fixed64, fixed32:
			size := 8
			if t&7 == fixed32 {
				size = 4
			}
			if len(b) < size {
				return errFormat
			}
			b = b[size:]
			continue
		case length:
			if n, k = binary.Uvarint(b); k <= 0 || n > uint64(len(b)-k) {
				return errFormat
			}
			p, b = b[k:k+int(n):k+int(n)], b[k+int(n):]
			n = 0
		default:
			return errFormat
		}
		if err := f(int(t>>3), n, p); err != nil {
			return err
		}
	}
	return nil
}
