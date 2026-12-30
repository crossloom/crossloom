package j

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/pion/webrtc/v4"

	"github.com/crossloom/crossloom/transport/rtc/internal/j/colibri"
	"github.com/crossloom/crossloom/transport/rtc/internal/j/jingle"
	"github.com/crossloom/crossloom/transport/rtc/internal/j/peer"
	"github.com/crossloom/crossloom/transport/rtc/internal/j/xmpp"
	"github.com/crossloom/crossloom/transport/rtc/internal/logger"
	"github.com/crossloom/crossloom/transport/rtc/internal/ws"
)

type Config struct {
	Host string // e.g. "meet.cryptopro.ru"
	Room string // e.g. "myroom"
	Nick string // display name
	// for config.js and bosh, and for the websockets
	HTTPClient *http.Client
	Dialer     ws.Dialer
}

type ICEServer struct {
	URLs       []string
	Username   string
	Credential string
}

type ServerAuthInfo struct {
	Ready                  bool              `json:"ready"`
	AuthenticationRequired bool              `json:"authentication_required"`
	ExternalAuth           bool              `json:"external_auth"`
	GuestAccess            bool              `json:"guest_access"`
	AnonymousXMPP          bool              `json:"anonymous_xmpp"`
	VisitorsSupported      bool              `json:"visitors_supported"`
	Properties             map[string]string `json:"properties,omitempty"`
}

type Message struct {
	From string // nickname of sender (resource part of JID)
	Body string
}

// returns a channel that delivers incoming groupchat messages
func (s *Session) Messages() <-chan Message {
	out := make(chan Message, 32)
	go func() {
		defer close(out)
		for stanza := range s.Conn.Stanzas() {
			if !strings.Contains(stanza, "type='groupchat'") && !strings.Contains(stanza, `type="groupchat"`) &&
				!strings.Contains(stanza, "type='chat'") && !strings.Contains(stanza, `type="chat"`) {
				continue
			}
			body := extractTagText(stanza, "body")
			if body == "" {
				continue
			}
			from := extractAttrAny(stanza, "from")
			// from = room@conference.host/nick
			nick := from
			if i := strings.LastIndex(from, "/"); i != -1 {
				nick = from[i+1:]
			}
			// skip our own echo
			if nick == s.Conn.Nick() {
				continue
			}
			out <- Message{From: nick, Body: body}
		}
	}()
	return out
}

func extractTagText(s, tag string) string {
	open := "<" + tag + ">"
	i := strings.Index(s, open)
	if i == -1 {
		return ""
	}
	i += len(open)
	end := strings.Index(s[i:], "</"+tag+">")
	if end == -1 {
		return ""
	}
	return unescapeXML(s[i : i+end])
}

func extractAttrAny(s, attr string) string {
	for _, q := range []string{`'`, `"`} {
		key := attr + "=" + q
		i := strings.Index(s, key)
		if i == -1 {
			continue
		}
		i += len(key)
		end := strings.Index(s[i:], q)
		if end == -1 {
			continue
		}
		return s[i : i+end]
	}
	return ""
}

func unescapeXML(s string) string {
	r := strings.NewReplacer("&lt;", "<", "&gt;", ">", "&quot;", `"`, "&apos;", "'", "&amp;", "&")
	return r.Replace(s)
}

type Session struct {
	JID     string
	RoomJID string

	ICEServers []ICEServer

	ColibriWS  string // bridge WebSocket URL — use for sending EndpointMessage to other participants
	ServerAuth ServerAuthInfo
	Conn       *xmpp.Conn

	bridge    colibri.Bridge
	bridgeMu  sync.Mutex
	sctpDC    *webrtc.DataChannel
	sctpReady chan struct{}
	room      string
	jingleSID string
	initiator string
	dialer    ws.Dialer
}

// the type returned by the Bridge() channel, see internal/colibri.Message
type BridgeMessage = colibri.Message

// sends ReceiverVideoConstraints to the bridge, telling JVB to forward video
// streams to this endpoint
func (s *Session) RequestVideo(ctx context.Context, maxHeight int) error {
	if err := s.OpenBridge(ctx); err != nil {
		return err
	}
	return s.bridge.SendJSON(map[string]any{
		"colibriClass":       "ReceiverVideoConstraints",
		"lastN":              -1,
		"defaultConstraints": map[string]any{"maxHeight": maxHeight},
	})
}

// connects to the Jitsi bridge channel (colibri-ws) using the URL from the
// Jingle session-initiate
func (s *Session) OpenBridge(ctx context.Context) error {
	s.bridgeMu.Lock()
	defer s.bridgeMu.Unlock()
	if s.bridge != nil {
		return nil
	}
	if s.ColibriWS != "" {
		br, err := colibri.Dial(ctx, s.ColibriWS, s.dialer)
		if err != nil {
			return err
		}
		s.bridge = br
		return nil
	}
	return fmt.Errorf("no colibri-ws URL; use OpenBridgeSCTP(pc) for SCTP datachannel")
}

// creates the DataChannel on the PeerConnection BEFORE Accept, so it gets
// included in the SDP answer
func (s *Session) PrepareBridgeSCTP(pc *webrtc.PeerConnection) error {
	s.bridgeMu.Lock()
	defer s.bridgeMu.Unlock()
	if s.bridge != nil {
		return nil
	}

	ordered := true
	dc, err := pc.CreateDataChannel("JVB data channel", &webrtc.DataChannelInit{
		Protocol: strPtr("http://jitsi.org/protocols/colibri"),
		Ordered:  &ordered,
	})
	if err != nil {
		return fmt.Errorf("create datachannel: %w", err)
	}

	opened := make(chan struct{}, 1)
	dc.OnOpen(func() {
		select {
		case opened <- struct{}{}:
		default:
		}
	})
	s.sctpDC = dc
	s.sctpReady = opened
	return nil
}

// waits for the DataChannel created by PrepareBridgeSCTP to open (after
// ICE/DTLS completes via Accept), then wraps it as the bridge
func (s *Session) WaitBridgeSCTP(ctx context.Context) error {
	s.bridgeMu.Lock()
	if s.bridge != nil {
		s.bridgeMu.Unlock()
		return nil
	}
	dc := s.sctpDC
	ready := s.sctpReady
	s.bridgeMu.Unlock()

	if dc == nil || ready == nil {
		return fmt.Errorf("call PrepareBridgeSCTP before WaitBridgeSCTP")
	}

	select {
	case <-ready:
	case <-ctx.Done():
		return ctx.Err()
	}

	br := colibri.WrapDataChannel(dc)
	// send ClientHello and wait for ServerHello, this confirms JVB has
	// registered our endpoint for message routing
	if err := br.SendJSON(map[string]any{"colibriClass": "ClientHello"}); err != nil {
		return fmt.Errorf("send ClientHello: %w", err)
	}
	if err := waitServerHello(ctx, br); err != nil {
		return fmt.Errorf("wait ServerHello: %w", err)
	}
	s.bridgeMu.Lock()
	s.bridge = br
	s.sctpDC = nil
	s.sctpReady = nil
	s.bridgeMu.Unlock()
	return nil
}

func strPtr(s string) *string { return &s }

// reads from the bridge until ServerHello arrives, then re-delivers any
// messages received before it
func waitServerHello(ctx context.Context, br colibri.Bridge) error {
	var buffered []colibri.Message
	for {
		select {
		case m, ok := <-br.Messages():
			if !ok {
				return fmt.Errorf("bridge closed before ServerHello")
			}
			if m.Class == "ServerHello" {
				// replay buffered messages back into the bridge incoming
				// channel so callers don't miss them
				if c, ok := br.(*colibri.SCTPBridge); ok {
					c.PrependMessages(buffered)
				}
				return nil
			}
			buffered = append(buffered, m)
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// SetBridge sets an externally-provided Bridge (e.g. SCTP DataChannel wrapper)
func (s *Session) Bridge() colibri.Bridge {
	s.bridgeMu.Lock()
	defer s.bridgeMu.Unlock()
	return s.bridge
}

// sends arbitrary opaque bytes through the bridge channel as a single broadcast
// EndpointMessage
func (s *Session) BridgeSendRaw(to string, data []byte) error {
	br := s.Bridge()
	if br == nil {
		return fmt.Errorf("bridge not open; call OpenBridge first")
	}
	return br.SendRaw(to, data)
}

// sends a JSON EndpointMessage (broadcast or unicast). extras are merged at the
// top level (e.g. {"text"
func (s *Session) BridgeSendMessage(to string, extras map[string]any) error {
	br := s.Bridge()
	if br == nil {
		return fmt.Errorf("bridge not open; call OpenBridge first")
	}
	return br.SendEndpointMessage(to, extras)
}

func (s *Session) BridgeMessages() <-chan BridgeMessage {
	br := s.Bridge()
	if br == nil {
		return nil
	}
	return br.Messages()
}

func (s *Session) BridgeTrySendRaw(to string, data []byte) error {
	br := s.Bridge()
	if br == nil {
		return fmt.Errorf("bridge not open; call OpenBridge first")
	}
	return br.TrySendRaw(to, data)
}

// returns how many outgoing bridge messages are waiting to be sent
func (s *Session) BridgeSendQueueDepth() int {
	br := s.Bridge()
	if br == nil {
		return 0
	}
	return br.SendQueueDepth()
}

// reports whether the bridge outgoing queue has free room
func (s *Session) BridgeCanSend() bool {
	br := s.Bridge()
	if br == nil {
		return false
	}
	return br.CanSend()
}

// returns a *peer.Negotiator wired to this session for use with a pion
// PeerConnection
func (s *Session) Negotiator() *peer.Negotiator {
	return &peer.Negotiator{
		XMPP:         s.Conn,
		JingleStanza: s.Conn.LastJingleStanza(),
		RoomJID:      s.RoomJID,
	}
}

// blocks until Jicofo sends a NEW session-initiate (e.g. after
// session-terminate with reason "moving" or "general-error")
func (s *Session) WaitJingleReinitiate(ctx context.Context) (string, error) {
	return s.Conn.WaitJingle(ctx)
}

// takes the address of the bridge websocket from the last offer; a bridge
// without sctp has nothing else
func (s *Session) TakeColibriWS() {
	s.ColibriWS = ""
	if s.Conn == nil {
		return
	}
	jng, err := jingle.ParseStanza(s.Conn.LastJingleStanza())
	if err != nil || jng == nil {
		return
	}
	for _, c := range jng.Contents {
		if c.Transport == nil {
			continue
		}
		for _, w := range c.Transport.WebSockets {
			if w.URL != "" {
				s.ColibriWS = w.URL
				return
			}
		}
	}
}

func (s *Session) OnReinitiate(ctx context.Context, cb func(stanza string)) {
	go func() {
		for {
			stanza, err := s.Conn.WaitJingle(ctx)
			if err != nil {
				return
			}
			cb(stanza)
		}
	}()
}

// returns the list of other participants currently in the MUC room (their MUC
// nicks, typically first 8 chars of UUID)
func (s *Session) Endpoints() []string {
	return s.Conn.Occupants()
}

// leaves the MUC and rejoins immediately WITHOUT waiting for session-initiate
func (s *Session) Rejoin(ctx context.Context, nick string) error {
	s.bridgeMu.Lock()
	if s.bridge != nil {
		_ = s.bridge.Close()
		s.bridge = nil
	}
	s.bridgeMu.Unlock()

	if err := s.Conn.LeaveMUCWait(s.room, 5*time.Second); err != nil {
		logger.Debugf("j: rejoin leave-muc failed: %v (fire-and-forget)", err)
		_ = s.Conn.LeaveMUC(s.room)
		time.Sleep(200 * time.Millisecond)
	} else {
		logger.Debugf("j: rejoin leave-muc ok for room %s", s.room)
	}

	if nick == "" {
		nick = s.Conn.Nick()
	}
	logger.Debugf("j: rejoin joining room %s as %s", s.room, nick)
	return s.Conn.JoinMUC(ctx, s.room, nick)
}

// returns the underlying XMPP connection so callers can issue raw XMPP/Jingle
// stanzas
func (s *Session) LowLevel() *xmpp.Conn { return s.Conn }

func (s *Session) IceConfig() webrtc.Configuration {
	var srvs []webrtc.ICEServer
	for _, ice := range s.ICEServers {
		srvs = append(srvs, webrtc.ICEServer{
			URLs:       ice.URLs,
			Username:   ice.Username,
			Credential: ice.Credential,
		})
	}
	return webrtc.Configuration{
		ICEServers:         srvs,
		ICETransportPolicy: webrtc.ICETransportPolicyAll,
	}
}

func (s *Session) Accept(sdp string) error {
	return s.Conn.SendSessionAccept(s.jingleSID, s.initiator, s.RoomJID, sdp)
}

func (s *Session) Chat(msg string) error {
	return s.Conn.SendGroupchat(s.RoomJID, msg)
}

func (s *Session) RaiseHand() error {
	return s.Conn.RaiseHand(s.room)
}

func (s *Session) LowerHand() error {
	return s.Conn.LowerHand(s.room)
}

func (s *Session) Close() error {
	s.bridgeMu.Lock()
	if s.bridge != nil {
		_ = s.bridge.Close()
		s.bridge = nil
	}
	s.bridgeMu.Unlock()

	if s.room != "" {
		// wait for Prosody to echo our unavailable presence back
		if err := s.Conn.LeaveMUCWait(s.room, 5*time.Second); err != nil {
			// log the failure so callers can correlate ghost-participant
			// reports with concrete handshake outcomes
			logger.Debugf("j: leave-muc handshake failed for room %s: %v (falling back to fire-and-forget)", s.room, err)
			_ = s.Conn.LeaveMUC(s.room)
			time.Sleep(200 * time.Millisecond)
		} else {
			logger.Debugf("j: leave-muc handshake ok for room %s", s.room)
		}
	}
	return s.Conn.Close()
}

// connects to the room without waiting for Jingle session
func JoinMUC(ctx context.Context, cfg Config) (*Session, error) {
	if cfg.Host == "" || cfg.Room == "" {
		return nil, fmt.Errorf("host and room are required")
	}
	if cfg.Nick == "" {
		cfg.Nick = "j-client"
	}

	conn, err := xmpp.Dial(ctx, cfg.Host, cfg.Room, cfg.HTTPClient, cfg.Dialer)
	if err != nil {
		return nil, fmt.Errorf("xmpp dial: %w", err)
	}

	if err := conn.AllocateFocus(ctx, cfg.Room); err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("allocate focus: %w", err)
	}
	serverAuth := convertFocusInfo(conn.FocusInfo())

	services, err := conn.DiscoverServices(ctx)
	if err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("discover services: %w", err)
	}

	if err := conn.JoinMUC(ctx, cfg.Room, cfg.Nick); err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("join muc: %w", err)
	}

	return &Session{
		JID:        conn.JID(),
		RoomJID:    fmt.Sprintf("%s@%s", cfg.Room, conn.MUCDomain()),
		ICEServers: convertICE(services),
		ServerAuth: serverAuth,
		Conn:       conn,
		room:       cfg.Room,
		dialer:     cfg.Dialer,
	}, nil
}

func convertFocusInfo(info xmpp.FocusInfo) ServerAuthInfo {
	return ServerAuthInfo{
		Ready:                  info.Ready,
		AuthenticationRequired: info.AuthenticationRequired,
		ExternalAuth:           info.ExternalAuth,
		GuestAccess:            info.AnonymousXMPP && info.Ready,
		AnonymousXMPP:          info.AnonymousXMPP,
		VisitorsSupported:      info.VisitorsSupported,
		Properties:             info.Properties,
	}
}

func convertICE(services []xmpp.Service) []ICEServer {
	var servers []ICEServer
	for _, s := range services {
		url, ok := iceServiceURL(s)
		if !ok {
			continue
		}
		// pion validates TURN/TURNS servers inside NewPeerConnection and fails
		// the whole configuration ("no turn server credentials") when the
		// username or password is missing
		if strings.HasPrefix(url, "turn:") || strings.HasPrefix(url, "turns:") {
			if s.Username == "" || s.Password == "" {
				continue
			}
		}
		servers = append(servers, ICEServer{
			URLs:       []string{url},
			Username:   s.Username,
			Credential: s.Password,
		})
	}
	return servers
}

// renders one XEP-0215 service as an RFC 7064/7065 STUN/TURN URI. Servers may
// advertise services with a missing port or transport
func iceServiceURL(s xmpp.Service) (string, bool) {
	scheme := strings.ToLower(strings.TrimSpace(s.Type))
	var defaultPort string
	switch scheme {
	case "stun", "turn":
		defaultPort = "3478"
	case "stuns", "turns":
		defaultPort = "5349"
	default:
		return "", false
	}

	host := strings.TrimSpace(s.Host)
	// unwrap a pre-bracketed IPv6 literal; net.JoinHostPort re-brackets any
	// host containing a colon and would otherwise double the brackets
	if strings.HasPrefix(host, "[") && strings.HasSuffix(host, "]") {
		host = host[1 : len(host)-1]
	}
	if host == "" || strings.ContainsAny(host, "[]?#/@% \t\r\n") {
		return "", false
	}
	// net.JoinHostPort brackets any host containing a colon, so a non-IPv6 host
	// like "evil:host" would render as "stun:[evil:host]:3478"
	if strings.Contains(host, ":") && net.ParseIP(host) == nil {
		return "", false
	}

	port := strings.TrimSpace(s.Port)
	if port == "" {
		port = defaultPort
	}
	if n, err := strconv.Atoi(port); err != nil || n < 1 || n > 65535 {
		return "", false
	}

	url := scheme + ":" + net.JoinHostPort(host, port)
	if scheme == "turn" || scheme == "turns" {
		switch transport := strings.ToLower(strings.TrimSpace(s.Transport)); transport {
		case "udp", "tcp":
			url += "?transport=" + transport
		}
	}
	return url, true
}
