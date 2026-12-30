package salutejazz

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/crossloom/crossloom/transport/rtc/internal/uuid"
	"github.com/crossloom/crossloom/transport/rtc/internal/ws"

	"github.com/crossloom/crossloom/transport/rtc/internal/engine/lkdata"
	"github.com/crossloom/crossloom/transport/rtc/internal/logger"
	"github.com/crossloom/crossloom/transport/rtc/internal/protect"
)

type envOut struct {
	RoomID    string          `json:"roomId"`
	Payload   json.RawMessage `json:"payload,omitempty"`
	Event     string          `json:"event"`
	GroupID   string          `json:"groupId,omitempty"`
	RequestID string          `json:"requestId"`
}

type envIn struct {
	Event         string          `json:"event"`
	RequestID     string          `json:"requestId"`
	RoomID        string          `json:"roomId"`
	GroupID       string          `json:"groupId"`
	ParticipantID string          `json:"participantId"`
	Payload       json.RawMessage `json:"payload"`
}

// a client media payload: the method first, then the one field that method
// carries, in the order the web client writes them
type mediaIn struct {
	Method      string         `json:"method"`
	Description *sdpOut        `json:"description,omitempty"`
	Candidates  []iceCandidate `json:"rtcIceCandidates,omitempty"`
	PingReq     *pingRequest   `json:"ping_req,omitempty"`
}

type sdpOut struct {
	SDP  string `json:"sdp"`
	Type string `json:"type"`
}

// carries the last measured round trip, as the web client's does
type pingRequest struct {
	Timestamp int64 `json:"timestamp"`
	RTT       int64 `json:"rtt"`
}

// the join payload, field for field as the web client sends it
type joinRequest struct {
	Password          string            `json:"password"`
	ParticipantName   string            `json:"participantName"`
	SupportedFeatures supportedFeatures `json:"supportedFeatures"`
	IsSilent          bool              `json:"isSilent"`
}

// what the web client claims it can handle
type supportedFeatures struct {
	AttachedRooms  bool `json:"attachedRooms"`
	SessionGroups  bool `json:"sessionGroups"`
	Transcription  bool `json:"transcription"`
	Interpretation bool `json:"interpretation"`
}

// a media-out payload: one LiveKit signal method plus the field that method
// carries
type mediaPayload struct {
	Method           string              `json:"method"`
	Configuration    *rtcConfiguration   `json:"configuration"`
	Description      *sdpDescription     `json:"description"`
	RTCIceCandidates []iceCandidate      `json:"rtcIceCandidates"`
	PongResp         *pongResponse       `json:"pong_resp"`
	Join             *roomState          `json:"join"`
	Update           *participantsUpdate `json:"update"`
}

// what rtc:participants:update carries: a roster update, under an "update"
// object
type participantsUpdate struct {
	Participants []participant `json:"participants"`
}

type roomState struct {
	OtherParticipants []participant `json:"otherParticipants"`
}

// the payload of a participant-left event: the participant the connector is
// reporting gone
type participantLeft struct {
	ParticipantID string `json:"participantId"`
	Participant   struct {
		ParticipantID string `json:"participantId"`
	} `json:"participant"`
}

// who the event names, whichever of the two shapes it came in
func (p participantLeft) identity() string {
	if p.ParticipantID != "" {
		return p.ParticipantID
	}
	return p.Participant.ParticipantID
}

type participant = lkdata.Participant

type rtcConfiguration struct {
	ICEServers []iceServer `json:"iceServers"`
}

type iceServer struct {
	URLs       []string `json:"urls"`
	Username   string   `json:"username"`
	Credential string   `json:"credential"`
}

type sdpDescription struct {
	Type string `json:"type"`
	SDP  string `json:"sdp"`
}

type iceCandidate struct {
	Candidate        string  `json:"candidate"`
	SDPMid           *string `json:"sdpMid"`
	SDPMLineIndex    *uint16 `json:"sdpMLineIndex"`
	UsernameFragment *string `json:"usernameFragment,omitempty"`
	Target           string  `json:"target"`
}

type pongResponse struct {
	LastPingTimestamp json.RawMessage `json:"lastPingTimestamp"`
	Timestamp         json.RawMessage `json:"timestamp"`
}

// the subset of join-response this engine needs: who we are, and the LiveKit
// room name every later frame has to echo
type joinResponse struct {
	MeetingID   string `json:"meetingId"`
	Participant struct {
		ParticipantID string `json:"participantId"`
	} `json:"participant"`
	ParticipantGroup struct {
		GroupID string `json:"groupId"`
	} `json:"participantGroup"`
}

type serverError struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

// opens the connector socket and publishes it as the session's single writer
// target
func (s *Session) dialWebSocket(gen *generation) (*ws.Conn, error) {
	dialer := protect.NewWebSocketDialer(wsHandshakeTimeout, s.resolver)
	header := http.Header{}
	header.Set("Origin", webOrigin)
	header.Set("User-Agent", webUserAgent)

	conn, resp, err := dialer.Dial(s.signalingURL(), header)
	if resp != nil && resp.Body != nil {
		_ = resp.Body.Close()
	}
	if err != nil {
		return nil, fmt.Errorf("salutejazz dial connector: %w", err)
	}
	conn.SetReadLimit(wsReadLimit)

	// publishing and closing the socket share wsMu, and teardown closes done
	// before it takes the lock
	gen.wsMu.Lock()
	if gen.isDone() {
		gen.wsMu.Unlock()
		_ = conn.Close()
		return nil, ErrSessionClosed
	}
	gen.ws = conn
	gen.wsMu.Unlock()
	return conn, nil
}

func (g *generation) closeSocket() {
	g.wsMu.Lock()
	conn := g.ws
	g.ws = nil
	g.wsMu.Unlock()
	if conn == nil {
		return
	}
	_ = conn.WriteControl(ws.CloseMessage,
		ws.FormatCloseMessage(ws.CloseNormalClosure, ""),
		time.Now().Add(time.Second))
	_ = conn.Close()
}

// the single writer path: it owns wsMu (gorilla permits one concurrent writer)
// and bounds the write
func (g *generation) writeJSON(v any) error {
	g.wsMu.Lock()
	defer g.wsMu.Unlock()
	if g.ws == nil {
		return ErrWebSocketClosed
	}
	_ = g.ws.SetWriteDeadline(time.Now().Add(wsWriteTimeout))
	if err := g.ws.WriteJSON(v); err != nil {
		return fmt.Errorf("salutejazz ws write: %w", err)
	}
	return nil
}

func (s *Session) envelope(gen *generation, event string, payload any) (envOut, error) {
	raw, err := json.Marshal(payload)
	if err != nil {
		return envOut{}, fmt.Errorf("salutejazz marshal %s payload: %w", event, err)
	}
	return envOut{
		RoomID:    s.roomID(),
		Payload:   raw,
		Event:     event,
		GroupID:   gen.groupID(),
		RequestID: uuid.New(),
	}, nil
}

// wraps one payload in the client envelope and writes it
func (s *Session) sendEnvelope(gen *generation, event string, payload any) error {
	frame, err := s.envelope(gen, event, payload)
	if err != nil {
		return err
	}
	return gen.writeJSON(frame)
}

// writes one media-in frame carrying a LiveKit signal method
func (s *Session) sendMedia(gen *generation, payload mediaIn) error {
	return s.sendEnvelope(gen, eventMediaIn, payload)
}

func (s *Session) sendJoin(gen *generation) error {
	frame, err := s.envelope(gen, eventJoin, joinRequest{
		Password:        s.password(),
		ParticipantName: s.name,
		SupportedFeatures: supportedFeatures{
			AttachedRooms:  true,
			SessionGroups:  true,
			Transcription:  true,
			Interpretation: true,
		},
		IsSilent: false,
	})
	if err != nil {
		return err
	}
	storeString(&gen.joinReqID, frame.RequestID)
	return gen.writeJSON(frame)
}

func (s *Session) readLoop(gen *generation, conn *ws.Conn) {
	for {
		_ = conn.SetReadDeadline(time.Now().Add(wsReadTimeout))
		var frame envIn
		if err := conn.ReadJSON(&frame); err != nil {
			// a generation that has been torn down closed this socket on
			// purpose - Close, or a Connect giving up
			if !s.closed.Load() && !gen.isDone() {
				logger.Debugf("salutejazz: signaling read: %v", err)
				s.queueReconnect()
			}
			return
		}
		s.handleEnvelope(gen, frame)
	}
}

func (s *Session) handleEnvelope(gen *generation, frame envIn) {
	if frame.GroupID != "" && gen.groupID() == "" {
		storeString(&gen.group, frame.GroupID)
	}
	switch frame.Event {
	case eventJoinResponse:
		s.handleJoinResponse(gen, frame.Payload)
	case eventMediaOut:
		s.handleMediaOut(gen, frame.Payload)
	case eventParticipantLeft:
		s.handleParticipantLeft(gen, frame)
	case eventError:
		s.handleServerError(gen, frame)
	default:
		logger.Debugf("salutejazz: event %s", frame.Event)
	}
}

func (s *Session) handleParticipantLeft(gen *generation, frame envIn) {
	identity := frame.ParticipantID
	if identity == "" {
		var gone participantLeft
		if err := json.Unmarshal(frame.Payload, &gone); err != nil {
			logger.Debugf("salutejazz: participant-left: %v", err)
			return
		}
		identity = gone.identity()
	}
	if identity == "" {
		logger.Debugf("salutejazz: participant-left named nobody")
		return
	}
	gen.plane.Depart(identity)
	logger.Debugf("salutejazz: participant-left, %d others still in the room", len(gen.remoteIdentities()))
}

// records who we are and the group id every later frame echoes
func (s *Session) handleJoinResponse(gen *generation, payload json.RawMessage) {
	var resp joinResponse
	if err := json.Unmarshal(payload, &resp); err != nil {
		logger.Debugf("salutejazz: join-response: %v", err)
		return
	}
	if resp.Participant.ParticipantID != "" {
		gen.plane.SetLocal(resp.Participant.ParticipantID)
	}
	if resp.ParticipantGroup.GroupID != "" {
		storeString(&gen.group, resp.ParticipantGroup.GroupID)
	}
	// the two ids name a real meeting and a real participant in it
	logger.Debugf("salutejazz: joined, participant id %d chars, meeting id %d chars",
		len(resp.Participant.ParticipantID), len(resp.MeetingID))
	s.notifyJoin(eventJoinResponse)
}

func (s *Session) handleMediaOut(gen *generation, payload json.RawMessage) {
	var media mediaPayload
	if err := json.Unmarshal(payload, &media); err != nil {
		logger.Debugf("salutejazz: media-out: %v", err)
		return
	}
	switch media.Method {
	case methodConfig:
		s.notifyJoin(methodConfig)
		gen.applyICEConfig(media.Configuration)
	case methodJoin:
		// the room as it was when this session arrived
		if media.Join != nil {
			gen.applyParticipants(media.Join.OtherParticipants)
		}
	case methodOffer:
		s.notifyJoin(methodOffer)
		if err := s.handleOffer(gen, media.Description); err != nil {
			logger.Warnf("salutejazz: subscriber offer: %v", err)
			s.reconnectAttempt(gen)
		}
	case methodAnswer:
		s.deliverAnswer(gen, media.Description)
	case methodICE:
		s.addRemoteICE(gen, media.RTCIceCandidates)
	case methodParticipants:
		if media.Update != nil {
			gen.applyParticipants(media.Update.Participants)
		}
	case methodPong:
		gen.resolvePong(media.PongResp)
	default:
		logger.Debugf("salutejazz: media-out %s", media.Method)
	}
}

// hands the SFU's answer to the publisher negotiation, which is the only thing
// waiting for one
func (s *Session) deliverAnswer(gen *generation, desc *sdpDescription) {
	if desc == nil {
		return
	}
	select {
	case gen.answer <- desc.SDP:
	default:
		logger.Debugf("salutejazz: unexpected rtc:answer")
	}
}

// decides what one error frame means for the session
func (s *Session) handleServerError(gen *generation, frame envIn) {
	var failure serverError
	if err := json.Unmarshal(frame.Payload, &failure); err != nil {
		logger.Warnf("salutejazz: server error frame: %v", err)
		return
	}
	code := strings.ToUpper(strings.TrimSpace(failure.Code))
	switch {
	case frame.RequestID != "" && frame.RequestID == gen.joinRequestID():
		logger.Warnf("salutejazz: the connector refused the join: %s", code)
		s.endAttempt(gen, endedReason("the connector refused the join", code))
	case roomIsGone(code):
		logger.Warnf("salutejazz: the connector says the room is gone: %s", code)
		s.endAttempt(gen, endedReason("the room is gone", code))
	default:
		// the code only: a message from the connector names the participant it
		// was raised for
		logger.Warnf("salutejazz: server error %s", code)
	}
}

// reports one handshake frame to the observer a test installed
func (s *Session) notifyJoin(event string) {
	if s.onJoinPayload != nil {
		s.onJoinPayload(event)
	}
}

// keeps the session alive on the connector's own cadence
func (s *Session) pingLoop(gen *generation) {
	ticker := time.NewTicker(s.pingInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			if gen.groupID() == "" {
				// the join has not been answered yet, and every frame after it
				// echoes the group the answer names
				continue
			}
			if err := s.ping(gen); err != nil {
				logger.Debugf("salutejazz: ping: %v", err)
				s.reconnectAttempt(gen)
				return
			}
		case <-gen.done:
			return
		case <-s.closeCh:
			return
		}
	}
}

// sends one rtc:ping and waits for the pong that answers it
func (s *Session) ping(gen *generation) error {
	sent, waiter := gen.awaitPong(time.Now().UnixMilli())
	defer gen.forgetPong(sent)

	err := s.sendMedia(gen, mediaIn{
		Method:  methodPing,
		PingReq: &pingRequest{Timestamp: sent, RTT: gen.rtt.Load()},
	})
	if err != nil {
		return err
	}
	timer := time.NewTimer(pongTimeout)
	defer timer.Stop()
	select {
	case <-waiter:
		gen.rtt.Store(time.Now().UnixMilli() - sent)
		return nil
	case <-timer.C:
		return ErrPongTimeout
	case <-gen.done:
		return ErrSessionClosed
	case <-s.closeCh:
		return ErrSessionClosed
	}
}

// registers a waiter for the ping about to go out and returns the timestamp to
// send it under
func (g *generation) awaitPong(sent int64) (int64, <-chan struct{}) {
	waiter := make(chan struct{})
	g.pongMu.Lock()
	defer g.pongMu.Unlock()
	for {
		if _, taken := g.pongWaiters[sent]; !taken {
			break
		}
		sent++
	}
	g.pongWaiters[sent] = waiter
	return sent, waiter
}

func (g *generation) forgetPong(sent int64) {
	g.pongMu.Lock()
	delete(g.pongWaiters, sent)
	g.pongMu.Unlock()
}

func (g *generation) resolvePong(resp *pongResponse) {
	var sent int64
	if resp != nil {
		sent = parseMillis(resp.LastPingTimestamp)
	}
	g.pongMu.Lock()
	defer g.pongMu.Unlock()
	if waiter, ok := g.pongWaiters[sent]; ok {
		delete(g.pongWaiters, sent)
		close(waiter)
		return
	}
	for key, waiter := range g.pongWaiters {
		delete(g.pongWaiters, key)
		close(waiter)
	}
}

// reads a millisecond timestamp the connector sends as a quoted int64, the way
// protobuf's JSON mapping renders one
func parseMillis(raw json.RawMessage) int64 {
	text := strings.Trim(string(raw), `"`)
	value, err := strconv.ParseInt(text, 10, 64)
	if err != nil {
		return 0
	}
	return value
}
