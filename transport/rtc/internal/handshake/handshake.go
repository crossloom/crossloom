// package handshake implements the session handshake
package handshake

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/crossloom/crossloom/transport/rtc/internal/framing"
)

// identifies the wire-format version
const ProtoVersion = 3

// gives every handshake a fresh 128-bit identity
const challengeSize = 16

// caps a single handshake frame. 64 KiB is comfortably larger than any
// legitimate HELLO/WELCOME payload and prevents memory blowups from malicious
// peers
const MaxMessageSize = 64 * 1024

// bounds how long either side will wait for the peer's reply before bailing out
const DefaultTimeout = 15 * time.Second

type MsgType string

const (
	// the client's first message
	TypeHello MsgType = "CLIENT_HELLO"
	// the server's success reply
	TypeWelcome MsgType = "SERVER_WELCOME"
	// the server's failure reply
	TypeReject MsgType = "SERVER_REJECT"
)

// sent by the client to begin a session
type Hello struct {
	Version   int     `json:"version"`
	Type      MsgType `json:"type"`
	DeviceID  string  `json:"device_id"`
	Challenge string  `json:"challenge"`
	// the client's X25519 public key for this hello, 64 hex; a client of an
	// earlier release sends none (session.go)
	Eph    string         `json:"eph,omitempty"`
	Claims map[string]any `json:"claims,omitempty"`
}

type Welcome struct {
	Version   int     `json:"version"`
	Type      MsgType `json:"type"`
	SessionID string  `json:"session_id"`
	PeerID    string  `json:"peer_id,omitempty"`
	Challenge string  `json:"challenge"`
	// the server's X25519 public key for this welcome, only in answer to a
	// hello with one
	Eph   string `json:"eph,omitempty"`
	Proof string `json:"proof,omitempty"`
}

type Reject struct {
	Version   int     `json:"version"`
	Type      MsgType `json:"type"`
	Reason    string  `json:"reason"`
	Challenge string  `json:"challenge,omitempty"`
}

// errors returned by Client and Server
var (
	ErrRejected          = errors.New("handshake rejected")
	ErrProtocolVersion   = errors.New("incompatible protocol version")
	ErrUnexpectedMessage = errors.New("unexpected handshake message")
	ErrFrameTooLarge     = framing.ErrFrameTooLarge
	ErrChallengeMismatch = errors.New("handshake challenge mismatch")
	ErrChallengeRequired = errors.New("handshake challenge required")
)

// invoked by Server after parsing CLIENT_HELLO. It returns the session ID to
// send back to the client, or an error to reject the connection
type AuthFunc func(deviceID string, claims map[string]any) (sessionID string, err error)

// performs the client side of the handshake on rw with a key share of its own
func Dial(rw io.ReadWriter, offer Offer) (Answer, error) {
	var err error
	if offer.challenge == "" {
		if offer.challenge, err = newChallenge(); err != nil {
			return Answer{}, err
		}
	}
	if offer.private == nil {
		if offer.private, err = newShare(); err != nil {
			return Answer{}, err
		}
	}
	return exchangeHello(rw, &offer)
}

// the body of the offer's hello, which the offer keeps: what the server signs
// is that very message (transcript)
func (o *Offer) encode() ([]byte, error) {
	hello := Hello{
		Version:   ProtoVersion,
		Type:      TypeHello,
		DeviceID:  o.DeviceID,
		Challenge: o.challenge,
		Claims:    o.Claims,
	}
	if o.private != nil {
		hello.Eph = hex.EncodeToString(o.private.PublicKey().Bytes())
	}
	body, err := json.Marshal(hello)
	if err != nil {
		return nil, fmt.Errorf("encode hello: %w", err)
	}
	o.hello = body
	return body, nil
}

// sends the hello of offer and reads until a reply to it
func exchangeHello(rw io.ReadWriter, offer *Offer) (Answer, error) {
	hello, err := offer.encode()
	if err != nil {
		return Answer{}, err
	}
	if err := framing.WriteBytes(rw, hello, MaxMessageSize); err != nil {
		return Answer{}, fmt.Errorf("send hello: handshake: %w", err)
	}

	var passed error // why a reply to this hello was passed over
	for {
		answer, matched, err := readReply(rw, offer)
		switch {
		case matched && err == nil:
			return answer, nil
		case matched && passed != nil:
			return Answer{}, fmt.Errorf("%w (%w)", passed, err)
		case matched:
			return Answer{}, err
		case err != nil:
			passed = err
		}
	}
}

func readReply(rw io.Reader, offer *Offer) (Answer, bool, error) {
	raw, err := readFrame(rw)
	if err != nil {
		return Answer{}, true, fmt.Errorf("read welcome: %w", err)
	}

	var probe struct {
		Type      MsgType `json:"type"`
		Challenge string  `json:"challenge"`
	}
	anyones := offer.ServerKey == nil
	if err := json.Unmarshal(raw, &probe); err != nil {
		return Answer{}, anyones, fmt.Errorf("parse reply: %w", err)
	}
	if probe.Challenge != offer.challenge {
		return Answer{}, false, nil
	}

	switch probe.Type {
	case TypeWelcome:
		return parseWelcome(raw, offer)
	case TypeReject:
		return Answer{}, anyones, parseReject(raw, offer.challenge)
	case TypeHello:
		return Answer{}, anyones, fmt.Errorf("%w: got %q", ErrUnexpectedMessage, probe.Type)
	default:
		return Answer{}, anyones, fmt.Errorf("%w: got %q", ErrUnexpectedMessage, probe.Type)
	}
}

func parseWelcome(raw []byte, offer *Offer) (Answer, bool, error) {
	var w Welcome
	if err := json.Unmarshal(raw, &w); err != nil {
		return Answer{}, offer.ServerKey == nil, fmt.Errorf("parse welcome: %w", err)
	}
	if w.Version != ProtoVersion {
		return Answer{}, offer.ServerKey == nil, fmt.Errorf("%w: server v%d, client v%d",
			ErrProtocolVersion, w.Version, ProtoVersion)
	}
	share, err := offer.share(&w)
	if err != nil {
		return Answer{}, false, err
	}
	return Answer{SessionID: w.SessionID, PeerID: w.PeerID, Share: share}, true, nil
}

func parseReject(raw []byte, challenge string) error {
	var r Reject
	if err := json.Unmarshal(raw, &r); err != nil {
		return fmt.Errorf("parse reject: %w", err)
	}
	if r.Challenge != challenge {
		return ErrChallengeMismatch
	}
	return fmt.Errorf("%w: %s", ErrRejected, r.Reason)
}

func newChallenge() (string, error) {
	var raw [challengeSize]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", fmt.Errorf("generate handshake challenge: %w", err)
	}

	return hex.EncodeToString(raw[:]), nil
}

func Accept(rw io.ReadWriter, auth AuthFunc, terms Terms) (Hello, string, error) {
	raw, err := readFrame(rw)
	if err != nil {
		return Hello{}, "", fmt.Errorf("read hello: %w", err)
	}

	var h Hello
	if parseErr := json.Unmarshal(raw, &h); parseErr != nil {
		_ = writeFrame(rw, Reject{Version: ProtoVersion, Type: TypeReject, Reason: "malformed hello"})
		return Hello{}, "", fmt.Errorf("parse hello: %w", parseErr)
	}
	if h.Type != TypeHello {
		_ = writeFrame(rw, Reject{Version: ProtoVersion, Type: TypeReject, Reason: "expected CLIENT_HELLO"})
		return h, "", fmt.Errorf("%w: got %q", ErrUnexpectedMessage, h.Type)
	}
	if h.Version != ProtoVersion {
		_ = writeFrame(rw, Reject{
			Version: ProtoVersion, Type: TypeReject,
			Reason: "protocol version mismatch", Challenge: h.Challenge,
		})
		return h, "", fmt.Errorf("%w: client v%d, server v%d",
			ErrProtocolVersion, h.Version, ProtoVersion)
	}
	if !validChallenge(h.Challenge) {
		_ = writeFrame(rw, Reject{
			Version: ProtoVersion, Type: TypeReject,
			Reason: "invalid handshake challenge", Challenge: h.Challenge,
		})
		return h, "", ErrChallengeRequired
	}

	sessionID, err := auth(h.DeviceID, h.Claims)
	if err != nil {
		_ = writeFrame(rw, Reject{
			Version: ProtoVersion, Type: TypeReject,
			Reason: err.Error(), Challenge: h.Challenge,
		})
		return h, "", fmt.Errorf("auth: %w", err)
	}

	welcome := Welcome{
		Version:   ProtoVersion,
		Type:      TypeWelcome,
		SessionID: sessionID,
		PeerID:    terms.PeerID,
		Challenge: h.Challenge,
	}
	// the session's keys are with the caller before the welcome is written: the
	// client may seal under them as soon as it has read it
	if err := terms.agree(raw, h.Eph, &welcome); err != nil {
		_ = writeFrame(rw, Reject{
			Version: ProtoVersion, Type: TypeReject,
			Reason: "invalid key share", Challenge: h.Challenge,
		})
		return h, "", err
	}
	if err := writeFrame(rw, welcome); err != nil {
		return h, sessionID, fmt.Errorf("send welcome: %w", err)
	}
	return h, sessionID, nil
}

func validChallenge(challenge string) bool {
	decoded, err := hex.DecodeString(challenge)
	return err == nil && len(decoded) == challengeSize
}

func writeFrame(w io.Writer, msg any) error {
	if err := framing.WriteJSON(w, msg, MaxMessageSize); err != nil {
		return fmt.Errorf("handshake: %w", err)
	}
	return nil
}

func readFrame(r io.Reader) ([]byte, error) {
	body, err := framing.ReadBytes(r, MaxMessageSize)
	if err != nil {
		return nil, fmt.Errorf("handshake: %w", err)
	}
	return body, nil
}
