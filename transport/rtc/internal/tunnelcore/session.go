package tunnelcore

import (
	"errors"
	"fmt"
	"io"

	"github.com/crossloom/crossloom/transport/rtc/internal/mux"

	"github.com/crossloom/crossloom/transport/rtc/internal/muxconn"
	"github.com/crossloom/crossloom/transport/rtc/internal/runtime"
	"github.com/crossloom/crossloom/transport/rtc/internal/transport"
)

var ErrUnknownSessionRole = errors.New("unknown smux role")

type SessionRole uint8

const (
	// creates smux client sessions
	ClientRole SessionRole = iota + 1
	// creates smux server sessions
	ServerRole
)

// owns the data session and its optional isolated control session
type SessionPair struct {
	DataConn       *muxconn.Conn
	DataSession    *mux.Session
	ControlConn    *muxconn.Conn
	ControlSession *mux.Session
}

// NewSessionPair with both conns sharing one pin group
func NewSessionPairGrouped(tr transport.Transport, group *muxconn.PinGroup, role SessionRole) (*SessionPair, error) {
	dataConn := muxconn.NewGrouped(tr, group)
	controlConn := muxconn.NewControlGrouped(tr, group)
	return NewSessionPairWithConns(tr, dataConn, controlConn, role)
}

// builds a pair from muxconns already installed by the caller
func NewSessionPairWithConns(
	tr transport.Transport,
	dataConn, controlConn *muxconn.Conn,
	role SessionRole,
) (*SessionPair, error) {
	dataSession, err := NewSession(dataConn, role, runtime.SmuxConfigFor(tr))
	if err != nil {
		_ = dataConn.Close()
		if controlConn != nil {
			_ = controlConn.Close()
		}
		return nil, fmt.Errorf("data smux session: %w", err)
	}

	pair := &SessionPair{
		DataConn:       dataConn,
		DataSession:    dataSession,
		ControlSession: dataSession,
	}
	if controlConn == nil {
		return pair, nil
	}
	pair.ControlConn = controlConn
	controlSession, err := NewSession(controlConn, role, runtime.ControlSmuxConfig(runtime.MaxPayload(tr)))
	if err != nil {
		_ = controlConn.Close()
		pair.ControlConn = nil
		return pair, fmt.Errorf("control smux session: %w", err)
	}
	pair.ControlSession = controlSession
	return pair, nil
}

func NewControlSessionGrouped(
	tr transport.Transport,
	group *muxconn.PinGroup,
	role SessionRole,
) (*muxconn.Conn, *mux.Session, error) {
	conn := muxconn.NewControlGrouped(tr, group)
	if conn == nil {
		return nil, nil, nil
	}
	session, err := NewSession(conn, role, runtime.ControlSmuxConfig(runtime.MaxPayload(tr)))
	if err != nil {
		_ = conn.Close()
		return nil, nil, fmt.Errorf("control smux session: %w", err)
	}
	return conn, session, nil
}

// creates one smux session with the constructor selected by role
func NewSession(conn io.ReadWriteCloser, role SessionRole, cfg *mux.Config) (*mux.Session, error) {
	switch role {
	case ClientRole:
		session, err := mux.Client(conn, cfg)
		if err != nil {
			return nil, fmt.Errorf("smux client: %w", err)
		}
		return session, nil
	case ServerRole:
		session, err := mux.Server(conn, cfg)
		if err != nil {
			return nil, fmt.Errorf("smux server: %w", err)
		}
		return session, nil
	default:
		return nil, fmt.Errorf("%w: %d", ErrUnknownSessionRole, role)
	}
}

// reports whether control uses a distinct muxconn and session
func (p *SessionPair) HasIsolatedControl() bool {
	return p != nil && p.ControlConn != nil
}

// closes data then control muxconns so late transport frames are discarded
func (p *SessionPair) CloseConns() error {
	if p == nil {
		return nil
	}
	var errs []error
	if p.DataConn != nil {
		errs = append(errs, p.DataConn.Close())
	}
	if p.ControlConn != nil {
		errs = append(errs, p.ControlConn.Close())
	}
	return errors.Join(errs...)
}

// deterministically closes sessions before their muxconns and returns all
func (p *SessionPair) Close() error {
	if p == nil {
		return nil
	}
	var errs []error
	if p.DataSession != nil {
		errs = append(errs, p.DataSession.Close())
	}
	if p.ControlSession != nil && p.ControlSession != p.DataSession {
		errs = append(errs, p.ControlSession.Close())
	}
	if err := p.CloseConns(); err != nil {
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}
