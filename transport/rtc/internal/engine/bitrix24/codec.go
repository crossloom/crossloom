// portions adapted from kulikov0/whitelist-bypass (MIT), its LiveKit JSON
// client

package bitrix24

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"time"

	"github.com/pion/webrtc/v4"

	"github.com/crossloom/crossloom/transport/rtc/internal/engine/lkdata"
)

const (
	// which of the client's peer connections a candidate belongs to
	targetPublisher  = "PUBLISHER"
	targetSubscriber = "SUBSCRIBER"

	stateActive = "ACTIVE"

	sdpOffer  = "offer"
	sdpAnswer = "answer"
)

type frameKind int

const (
	frameUnknown frameKind = iota
	frameJoin
	frameOffer
	frameAnswer
	frameTrickle
	frameUpdate
	frameLeave
	framePong
)

var kindNames = [...]string{"unknown", "join", sdpOffer, sdpAnswer, "trickle", "update", "leave", "pong"}

func (k frameKind) String() string { return kindNames[k] }

func (k frameKind) MarshalText() ([]byte, error) { return []byte(k.String()), nil }

var (
	errFrame  = errors.New("bitrix24: a frame is not one signal")
	errTarget = errors.New("bitrix24: unknown trickle target")

	// and keyShape keep what reaches a log line to the protocol's own words
	reasonShape = regexp.MustCompile(`^[A-Z_]{1,40}$`)
	keyShape    = regexp.MustCompile(`^[A-Za-z]{1,40}$`)
)

type serverFrame struct {
	Kind         frameKind                  `json:"kind"`
	Key          string                     `json:"key,omitempty"`
	Join         *joinInfo                  `json:"join,omitempty"`
	SDP          *webrtc.SessionDescription `json:"sdp,omitempty"`
	Trickle      *trickleInfo               `json:"trickle,omitempty"`
	Participants []lkdata.Participant       `json:"participants,omitempty"`
	Reason       string                     `json:"reason,omitempty"`
}

type joinInfo struct {
	Identity     string               `json:"identity"`
	SID          string               `json:"sid"`
	Others       []lkdata.Participant `json:"others"`
	ICEServers   []webrtc.ICEServer   `json:"iceServers"`
	PingInterval time.Duration        `json:"pingInterval"`
	PingTimeout  time.Duration        `json:"pingTimeout"`
}

type trickleInfo struct {
	Target    string                   `json:"target"`
	Candidate *webrtc.ICECandidateInit `json:"candidate,omitempty"`
	Final     bool                     `json:"final"`
}

type sdpBody struct {
	Type string `json:"type"`
	SDP  string `json:"sdp"`
}

type trickleOut struct {
	CandidateInit string `json:"candidateInit"`
	Target        string `json:"target"`
}

type pingBody struct {
	Timestamp int64 `json:"timestamp"`
	RTT       int   `json:"rtt"`
}

// writes a value the way a browser's JSON.stringify does
func encode(v any) []byte {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(v)
	return bytes.TrimSuffix(buf.Bytes(), []byte("\n"))
}

func encodeOffer(sdp string) []byte {
	return encode(struct {
		Offer sdpBody `json:"offer"`
	}{sdpBody{Type: sdpOffer, SDP: sdp}})
}

func encodeAnswer(sdp string) []byte {
	return encode(struct {
		Answer sdpBody `json:"answer"`
	}{sdpBody{Type: sdpAnswer, SDP: sdp}})
}

func encodeTrickle(c webrtc.ICECandidateInit, target string) []byte {
	return encode(struct {
		Trickle trickleOut `json:"trickle"`
	}{trickleOut{CandidateInit: string(encode(c)), Target: target}})
}

func encodePing(ms int64) []byte {
	return encode(struct {
		Ping pingBody `json:"pingReq"`
	}{pingBody{Timestamp: ms}})
}

// reads one server frame: an object with exactly one key, which names the
// signal
func decodeFrame(b []byte) (serverFrame, error) {
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(b, &raw); err != nil {
		return serverFrame{}, fmt.Errorf("%w: %w", errFrame, err)
	}
	if len(raw) != 1 {
		return serverFrame{}, errFrame
	}
	var f serverFrame
	var err error
	for key, body := range raw {
		f, err = decodeSignal(key, body)
	}
	if err != nil {
		return serverFrame{}, fmt.Errorf("%w: %w", errFrame, err)
	}
	return f, nil
}

func decodeSignal(key string, body json.RawMessage) (serverFrame, error) {
	switch key {
	case "join":
		return decodeJoin(body)
	case sdpOffer:
		return decodeDescription(body, frameOffer, webrtc.SDPTypeOffer)
	case sdpAnswer:
		return decodeDescription(body, frameAnswer, webrtc.SDPTypeAnswer)
	case "trickle":
		return decodeTrickle(body)
	case "participantJoined":
		return decodeJoined(body)
	case "participantLeft":
		return decodeLeft(body)
	case "leave":
		return decodeLeave(body)
	case "pongResp":
		return serverFrame{Kind: framePong}, nil
	default:
		if !keyShape.MatchString(key) {
			key = ""
		}
		return serverFrame{Kind: frameUnknown, Key: key}, nil
	}
}

func decodeJoin(body json.RawMessage) (serverFrame, error) {
	var join struct {
		Participant       lkdata.Participant   `json:"participant"`
		OtherParticipants []lkdata.Participant `json:"otherParticipants"`
		ICEServers        []struct {
			URLs       []string `json:"urls"`
			Username   string   `json:"username"`
			Credential string   `json:"credential"`
		} `json:"iceServers"`
		PingInterval int `json:"pingInterval"`
		PingTimeout  int `json:"pingTimeout"`
	}
	if err := json.Unmarshal(body, &join); err != nil {
		return serverFrame{}, fmt.Errorf("join: %w", err)
	}
	info := &joinInfo{
		Identity: join.Participant.Identity, SID: join.Participant.SID, Others: join.OtherParticipants,
		PingInterval: time.Duration(join.PingInterval) * time.Second,
		PingTimeout:  time.Duration(join.PingTimeout) * time.Second,
	}
	for _, srv := range join.ICEServers {
		info.ICEServers = append(info.ICEServers,
			webrtc.ICEServer{URLs: srv.URLs, Username: srv.Username, Credential: srv.Credential})
	}
	return serverFrame{Kind: frameJoin, Join: info}, nil
}

func decodeDescription(body json.RawMessage, kind frameKind, typ webrtc.SDPType) (serverFrame, error) {
	var desc sdpBody
	if err := json.Unmarshal(body, &desc); err != nil {
		return serverFrame{}, fmt.Errorf("description: %w", err)
	}
	return serverFrame{Kind: kind, SDP: &webrtc.SessionDescription{Type: typ, SDP: desc.SDP}}, nil
}

func decodeTrickle(body json.RawMessage) (serverFrame, error) {
	var in struct {
		CandidateInit string          `json:"candidateInit"`
		Target        json.RawMessage `json:"target"`
		Final         bool            `json:"final"`
	}
	if err := json.Unmarshal(body, &in); err != nil {
		return serverFrame{}, fmt.Errorf("trickle: %w", err)
	}
	info := &trickleInfo{Final: in.Final}
	switch string(in.Target) {
	case "", "0", `"PUBLISHER"`:
		info.Target = targetPublisher
	case "1", `"SUBSCRIBER"`:
		info.Target = targetSubscriber
	default:
		return serverFrame{}, errTarget
	}
	if in.CandidateInit != "" {
		var c webrtc.ICECandidateInit
		if err := json.Unmarshal([]byte(in.CandidateInit), &c); err != nil {
			return serverFrame{}, fmt.Errorf("trickle candidate: %w", err)
		}
		if c.Candidate != "" {
			info.Candidate = &c
		}
	}
	return serverFrame{Kind: frameTrickle, Trickle: info}, nil
}

// a participant as the two roster signals name one
type member struct {
	UserID string `json:"userId"`
	SID    string `json:"sid"`
}

func update(m member, state string) serverFrame {
	return serverFrame{Kind: frameUpdate, Participants: []lkdata.Participant{
		{SID: m.SID, Identity: m.UserID, State: state},
	}}
}

func decodeJoined(body json.RawMessage) (serverFrame, error) {
	var in struct {
		Participant member `json:"participant"`
	}
	if err := json.Unmarshal(body, &in); err != nil {
		return serverFrame{}, fmt.Errorf("participantJoined: %w", err)
	}
	return update(in.Participant, stateActive), nil
}

func decodeLeft(body json.RawMessage) (serverFrame, error) {
	var in member
	if err := json.Unmarshal(body, &in); err != nil {
		return serverFrame{}, fmt.Errorf("participantLeft: %w", err)
	}
	return update(in, lkdata.StateDisconnected), nil
}

func decodeLeave(body json.RawMessage) (serverFrame, error) {
	var in struct {
		Reason string `json:"reason"`
	}
	if err := json.Unmarshal(body, &in); err != nil {
		return serverFrame{}, fmt.Errorf("leave: %w", err)
	}
	if !reasonShape.MatchString(in.Reason) {
		in.Reason = ""
	}
	return serverFrame{Kind: frameLeave, Reason: in.Reason}, nil
}
