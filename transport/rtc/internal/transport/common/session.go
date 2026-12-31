package common

import (
	"context"
	"fmt"
	"time"

	"github.com/pion/webrtc/v4"

	"github.com/crossloom/crossloom/transport/rtc/internal/engine"
)

// the subset of engine.Session + engine.VideoTrackCapable the video-track
// transports rely on
type VideoSession interface {
	Connect(ctx context.Context) error
	Close() error
	SetReconnectCallback(cb func())
	SetShouldReconnect(fn func() bool)
	SetEndedCallback(cb func(string))
	WatchConnection(ctx context.Context)
	CanSend() bool
	Reconnect(reason string)
	AddTrack(track webrtc.TrackLocal) error
	SetTrackHandler(cb func(*webrtc.TrackRemote, *webrtc.RTPReceiver))
}

type SubscriberVideoSession interface {
	VideoSession
	// reports that the subscriber PC is connected even if the publisher PC has
	// not finished negotiating
	SubscriberCanSend() bool
}

type EngineVideoSession struct {
	session engine.Session
	vt      engine.VideoTrackCapable
}

func NewEngineVideoSession(sess engine.Session) (*EngineVideoSession, error) {
	vt, ok := sess.(engine.VideoTrackCapable)
	if !ok {
		_ = sess.Close()
		return nil, ErrVideoTrackUnsupported
	}
	return &EngineVideoSession{session: sess, vt: vt}, nil
}

// forwards the ceiling the engine's service polices, 0 when it polices none
func (v *EngineVideoSession) PublishRateLimit() int {
	return PublishRateLimit(v.session)
}

// reads the ceiling a session declares, in bytes a second, and returns 0 for a
// session that declares none
func PublishRateLimit(session any) int {
	limited, ok := session.(engine.PublishRateLimited)
	if !ok {
		return 0
	}
	return limited.PublishRateLimit()
}

// says how much the engine's relay adds to a round trip, 0 when the engine names
// nothing
func (v *EngineVideoSession) VideoHold() time.Duration { return VideoHold(v.session) }

func VideoHold(session any) time.Duration {
	if holder, ok := session.(engine.VideoHolder); ok {
		return holder.VideoHold()
	}
	return 0
}

// forwards the codec the engine's service takes, "" when the engine names none
// and the transport's own applies
func (v *EngineVideoSession) VideoCodec() string {
	return VideoCodec(v.session)
}

// reads the codec a session names for published video, "" for a session that
// names none
func VideoCodec(session any) string {
	selector, ok := session.(engine.VideoCodecSelector)
	if !ok {
		return ""
	}
	return selector.VideoCodec()
}

// forwards cb to an engine that reports its relay's keyframe requests, and says
// whether it does
func (v *EngineVideoSession) SetKeyframeRequestHandler(cb func()) bool {
	return OnKeyframeRequest(v.session, cb)
}

// registers cb with a session that reports keyframe requests and says whether
// it is one
func OnKeyframeRequest(session any, cb func()) bool {
	source, ok := session.(engine.KeyframeRequestSource)
	if !ok {
		return false
	}
	source.SetKeyframeRequestHandler(cb)
	return true
}

// forwards cb to an engine that reports the links it finds lost on its own, and
// says whether it does
func (v *EngineVideoSession) SetLinkLostHandler(cb func(reason string)) bool {
	return OnLinkLost(v.session, cb)
}

// registers cb with a session that reports lost links and says whether it is
// one
func OnLinkLost(session any, cb func(reason string)) bool {
	source, ok := session.(engine.LinkLossSource)
	if !ok {
		return false
	}
	source.SetLinkLostHandler(cb)
	return true
}

func (v *EngineVideoSession) Connect(ctx context.Context) error {
	if err := v.session.Connect(ctx); err != nil {
		return fmt.Errorf("connect: %w", err)
	}
	return nil
}

func (v *EngineVideoSession) Close() error {
	if err := v.session.Close(); err != nil {
		return fmt.Errorf("close: %w", err)
	}
	return nil
}

func (v *EngineVideoSession) SetReconnectCallback(cb func()) {
	v.session.SetReconnectCallback(cb)
}

func (v *EngineVideoSession) SetShouldReconnect(fn func() bool) { v.session.SetShouldReconnect(fn) }

func (v *EngineVideoSession) SetEndedCallback(cb func(string)) { v.session.SetEndedCallback(cb) }

func (v *EngineVideoSession) WatchConnection(ctx context.Context) { v.session.WatchConnection(ctx) }

// reports whether the engine is ready to send
func (v *EngineVideoSession) CanSend() bool { return v.session.CanSend() }

// reports whether the subscriber PC alone is ready
func (v *EngineVideoSession) SubscriberCanSend() bool { return v.session.SubscriberCanSend() }

// asks the engine to rebuild the provider connection
func (v *EngineVideoSession) Reconnect(reason string) { v.session.Reconnect(reason) }

func (v *EngineVideoSession) AddTrack(track webrtc.TrackLocal) error {
	if err := v.vt.AddVideoTrack(track); err != nil {
		return fmt.Errorf("add track: %w", err)
	}
	return nil
}

func (v *EngineVideoSession) SetTrackHandler(cb func(*webrtc.TrackRemote, *webrtc.RTPReceiver)) {
	v.vt.SetVideoTrackHandler(cb)
}
