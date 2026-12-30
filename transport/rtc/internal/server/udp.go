package server

import (
	"context"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/crossloom/crossloom/pkg/crossloom"

	"github.com/crossloom/crossloom/transport/rtc/internal/logger"
	"github.com/crossloom/crossloom/transport/rtc/internal/muxconn"
	"github.com/crossloom/crossloom/transport/rtc/internal/transport"
	"github.com/crossloom/crossloom/transport/rtc/internal/tunnelcore"
	"github.com/crossloom/crossloom/transport/rtc/internal/udpwire"
)

func udpAAD() []byte { return []byte(tunnelcore.UDPRecordAAD) }

const udpQueue = 256

type serverUDPKey struct {
	peerID string
	flowID uint64
}

// the packets of a client to one target. it implements crossloom.PacketConn
type Flow struct {
	s        *Server
	key      serverUDPKey
	endpoint udpwire.Endpoint
	// answers are sealed under the keys the flow was opened with
	group *muxconn.PinGroup
	in    chan []byte
	last  atomic.Int64
	done  chan struct{}
	once  sync.Once
}

func (f *Flow) Target() crossloom.Addr { return f.endpoint.Addr() }

func (f *Flow) ReadPacket(p []byte) (int, crossloom.Addr, error) {
	select {
	case b := <-f.in:
		return copy(p, b), f.endpoint.Addr(), nil
	case <-f.done:
		return 0, crossloom.Addr{}, net.ErrClosed
	}
}

// an answer from a domain is named after it
func (f *Flow) WritePacket(p []byte, from crossloom.Addr) (int, error) {
	f.touch()
	endpoint := f.endpoint
	if endpoint.Addr().IP.IsValid() {
		endpoint = udpwire.EndpointOf(from)
	}
	err := f.s.sendUDPFrame(f.key.peerID, f.group, udpwire.Frame{
		Type: udpwire.FrameTypePacket, FlowID: f.key.flowID, Endpoint: endpoint, Payload: p,
	})
	if err != nil {
		return 0, err
	}
	return len(p), nil
}

func (f *Flow) Close() error {
	f.s.udpMu.Lock()
	if f.s.udpFlows[f.key] == f {
		delete(f.s.udpFlows, f.key)
	}
	f.s.udpMu.Unlock()
	f.once.Do(func() { close(f.done) })
	return nil
}

func (f *Flow) touch() { f.last.Store(time.Now().UnixNano()) }

func (s *Server) onDatagram(record []byte) { s.handleDatagram("", record) }

func (s *Server) onPeerDatagram(peerID string, record []byte) { s.handleDatagram(peerID, record) }

func (s *Server) handleDatagram(peerID string, record []byte) {
	// some services name the sender of a datagram but not of the stream
	s.sessMu.RLock()
	if s.peerSessions[peerID] == nil {
		peerID = ""
	}
	s.sessMu.RUnlock()
	// nil until the handshake: nobody we know sends before it
	group := s.datagramGroup(peerID)
	if group == nil {
		return
	}
	wire, err := group.Open(nil, record, udpAAD())
	if err != nil {
		logger.Debugf("drop udp datagram: %v", err)
		return
	}
	frame, err := udpwire.Decode(wire)
	if err != nil {
		logger.Debugf("drop udp datagram: %v", err)
		return
	}
	key := serverUDPKey{peerID: peerID, flowID: frame.FlowID}
	if frame.Type == udpwire.FrameTypeClose {
		s.closeUDPFlows(func(k serverUDPKey) bool { return k == key })
		return
	}
	if s.udpSessionID(peerID) == "" {
		return
	}
	flow := s.udpFlow(key, frame.Endpoint, group)
	if flow == nil {
		return
	}
	flow.touch()
	select {
	case flow.in <- frame.Payload:
	default: // the reader is slow
	}
}

func (s *Server) udpFlow(key serverUDPKey, endpoint udpwire.Endpoint, group *muxconn.PinGroup) *Flow {
	s.udpMu.Lock()
	defer s.udpMu.Unlock()
	if flow := s.udpFlows[key]; flow != nil {
		return flow
	}
	if s.onFlow == nil || s.stopping() {
		return nil
	}
	flow := &Flow{
		s: s, key: key, endpoint: endpoint, group: group,
		in: make(chan []byte, udpQueue), done: make(chan struct{}),
	}
	flow.touch()
	s.udpFlows[key] = flow
	go s.onFlow(group.Key(), flow)
	return flow
}

func (s *Server) sendUDPFrame(peerID string, group *muxconn.PinGroup, frame udpwire.Frame) error {
	wire, err := udpwire.Encode(frame)
	if err != nil {
		return err
	}
	record, err := group.Seal(nil, wire, udpAAD())
	if err != nil {
		return err
	}
	if peerID != "" {
		if lane, ok := s.ln.(transport.PeerDatagramTransport); ok {
			return lane.SendDatagramTo(peerID, record)
		}
	}
	lane, ok := s.ln.(transport.DatagramTransport)
	if !ok {
		return transport.ErrDatagramUnsupported
	}
	return lane.SendDatagram(record)
}

func (s *Server) closeUDPFlows(which func(serverUDPKey) bool) {
	var ended []*Flow
	s.udpMu.Lock()
	for key, flow := range s.udpFlows {
		if which(key) {
			ended = append(ended, flow)
		}
	}
	s.udpMu.Unlock()
	for _, flow := range ended {
		_ = flow.Close()
	}
}

func (s *Server) closeAllUDPFlows() { s.closeUDPFlows(func(serverUDPKey) bool { return true }) }

// a target goes on sending to a peer that is gone
func (s *Server) closePeerUDPFlows(peerID string) {
	s.closeUDPFlows(func(k serverUDPKey) bool { return k.peerID == peerID })
}

func (s *Server) sweepUDPFlows(ctx context.Context, idle time.Duration) {
	ticker := time.NewTicker(max(idle/4, time.Millisecond))
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			var ended []*Flow
			s.udpMu.Lock()
			for _, flow := range s.udpFlows {
				if now.UnixNano()-flow.last.Load() >= int64(idle) {
					ended = append(ended, flow)
				}
			}
			s.udpMu.Unlock()
			for _, flow := range ended {
				_ = flow.Close()
			}
		}
	}
}

func (s *Server) udpSessionID(peerID string) string {
	if peerID == "" {
		return s.currentSessionID()
	}
	s.sessMu.RLock()
	ps := s.peerSessions[peerID]
	s.sessMu.RUnlock()
	if ps == nil {
		return ""
	}
	return ps.sid()
}

// the pin group of a peer, "" is the single link. nil until its key is known
func (s *Server) datagramGroup(peerID string) *muxconn.PinGroup {
	s.sessMu.RLock()
	group := s.group
	if peerID != "" {
		group = nil
		if ps := s.peerSessions[peerID]; ps != nil {
			group = ps.group
		}
	}
	s.sessMu.RUnlock()
	if group == nil || group.Pinned() == nil {
		return nil
	}
	return group
}
