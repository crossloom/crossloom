package client

// the client's side of a session's own keys (handshake/session.go,
// muxconn/session.go)

import (
	"errors"
	"fmt"

	"github.com/crossloom/crossloom/transport/rtc/internal/handshake"
	"github.com/crossloom/crossloom/transport/rtc/internal/muxconn"
)

var errNoSession = errors.New("no session is up")

// builds the data and control conns of one join, over one group
func (c *Client) newConns() (*muxconn.Conn, *muxconn.Conn) {
	c.keys.Renew()
	group := muxconn.PrePinned(c.keys, "")
	return muxconn.NewGrouped(c.ln, group), muxconn.NewControlGrouped(c.ln, group)
}

// has the hellos of this join preceded by a farewell under the keys of the
// session before it
func (c *Client) leavePrevious(data, control *muxconn.Conn) {
	if c.previous == nil {
		return
	}
	c.previous.Renew()
	if control != nil {
		control.SetLeaving(c.previous)
		return
	}
	data.SetLeaving(c.previous)
}

// takes the session the welcome agreed on into use: from here the conns of this
// join seal under its keys
func (c *Client) adopt(data, control *muxconn.Conn, share *handshake.Share) error {
	data.SetLeaving(nil)
	control.SetLeaving(nil)
	if share == nil {
		return nil
	}
	defer share.Wipe()
	keys, err := c.keys.Session(share.Shared, share.Salt)
	if err != nil {
		return fmt.Errorf("session keys: %w", err)
	}
	data.Group().Adopt(keys)
	c.previous = keys
	return nil
}

// seals one datagram under the keys of the session that is up
func (c *Client) sealDatagram(wire []byte) ([]byte, error) {
	group := c.datagramGroup()
	if group == nil {
		return nil, errNoSession
	}
	return group.Seal(nil, wire, udpAAD())
}

func (c *Client) openDatagram(record []byte) ([]byte, error) {
	group := c.datagramGroup()
	if group == nil {
		return nil, errNoSession
	}
	return group.Open(nil, record, udpAAD())
}

// the pin group of the session that is up
func (c *Client) datagramGroup() *muxconn.PinGroup {
	c.sessMu.RLock()
	defer c.sessMu.RUnlock()
	if c.conn == nil || c.sessionID == "" {
		return nil
	}
	return c.conn.Group()
}
