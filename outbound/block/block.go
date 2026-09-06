// Package block refuses every connection with crossloom.ErrRejected.
package block

import (
	"context"
	"encoding/json"
	"net"

	"github.com/crossloom/crossloom/pkg/crossloom"
)

func init() { crossloom.RegisterOutbound("block", New) }

type outbound struct{}

func New(raw json.RawMessage) (crossloom.Outbound, error) {
	var s struct{}
	if err := crossloom.DecodeSettings(raw, &s); err != nil {
		return nil, err
	}
	return outbound{}, nil
}

func (outbound) DialTCP(context.Context, *crossloom.Metadata) (net.Conn, error) {
	return nil, crossloom.ErrRejected
}

func (outbound) ListenUDP(context.Context, *crossloom.Metadata) (crossloom.PacketConn, error) {
	return nil, crossloom.ErrRejected
}

func (outbound) Close() error { return nil }
