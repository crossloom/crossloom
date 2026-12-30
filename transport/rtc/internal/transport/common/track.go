package common

import (
	"errors"
	"fmt"

	"github.com/pion/webrtc/v4"
)

var ErrVideoTrackUnsupported = errors.New("provider does not support video tracks")

// creates the local video track a transport publishes
func NewVideoTrack(
	capability webrtc.RTPCodecCapability,
	name string,
	options ...func(*webrtc.TrackLocalStaticRTP),
) (*webrtc.TrackLocalStaticSample, error) {
	track, err := webrtc.NewTrackLocalStaticSample(
		capability,
		name+"-"+RandomID(),
		RandomID(),
		options...,
	)
	if err != nil {
		return nil, fmt.Errorf("create local video track: %w", err)
	}

	return track, nil
}
