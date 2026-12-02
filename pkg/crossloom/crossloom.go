package crossloom

import (
	"context"
	"io"
	"net"
	"net/netip"
)

const APIVersion = 1

type Config struct {
	Name     string
	Address  string
	Listen   string
	Settings map[string]any
}

type Transport interface {
	Info() Info
	NewClient(Config) (Client, error)
	NewServer(Config) (Server, error)
}

type Client interface {
	Dial(context.Context) (Link, error)
	Close() error
}

type Server interface {
	Accept(context.Context) (Link, error)
	Close() error
}

type Link interface {
	Control(context.Context) (Stream, error)
	Capabilities() LinkCapabilities
	OpenStream(context.Context) (Stream, error)
	AcceptStream(context.Context) (Stream, error)
	Close() error
}

type Stream interface {
	io.ReadWriteCloser
	CloseWrite() error
	Reset() error
}

type Datagrammer interface {
	SendDatagram(context.Context, []byte) error
	RecvDatagram(context.Context) ([]byte, error)
}

// Rejecter takes ownership of an unauthenticated server link and its buffered prefix.
type Rejecter interface {
	Reject(ctx context.Context, buffered []byte) error
}

type LatencyClass uint8

const (
	LatencyUnknown LatencyClass = iota
	LatencyLow
	LatencyMedium
	LatencyHigh
)

type BandwidthClass uint8

const (
	BandwidthUnknown BandwidthClass = iota
	BandwidthLow
	BandwidthMedium
	BandwidthHigh
)

type Info struct {
	Name         string
	Datagrams    bool
	Latency      LatencyClass
	Bandwidth    BandwidthClass
	Confidential bool
}

type LinkCapabilities struct {
	Datagrams   bool
	MaxDatagram int
}

type Network uint8

const (
	TCP Network = iota + 1
	UDP
)

type UserID [16]byte

// Address holds an IP or a domain, not both.
type Address struct {
	IP     netip.Addr
	Domain string
	Port   uint16
}

type Metadata struct {
	Network    Network
	Source     netip.AddrPort
	Dest       Address
	Domain     string
	SNI        string
	InboundTag string
	User       UserID
	SessionID  uint64
}

type InboundFactory func(Config) (Inbound, error)

type Inbound interface {
	Start(context.Context, Handler) error
	Close() error
}

type Handler interface {
	HandleStream(context.Context, net.Conn, *Metadata)
	HandlePacket(context.Context, PacketConn, *Metadata)
}

// PacketConn represents one local UDP endpoint; addresses are relative to the application.
type PacketConn interface {
	ReadPacket(p []byte) (n int, dest Address, err error)
	WritePacket(p []byte, source Address) (n int, err error)
	Close() error
}
