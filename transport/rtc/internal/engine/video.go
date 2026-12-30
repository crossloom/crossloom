package engine

import (
	"sync"

	"github.com/pion/webrtc/v4"
)

type VideoTrackState struct {
	mu      sync.RWMutex
	tracks  []webrtc.TrackLocal
	handler func(*webrtc.TrackRemote, *webrtc.RTPReceiver)
}

// records a local video track for current and future connections
func (s *VideoTrackState) StoreVideoTrack(track webrtc.TrackLocal) {
	s.mu.Lock()
	s.tracks = append(s.tracks, track)
	s.mu.Unlock()
}

func (s *VideoTrackState) SetVideoTrackHandler(cb func(*webrtc.TrackRemote, *webrtc.RTPReceiver)) {
	s.mu.Lock()
	s.handler = cb
	s.mu.Unlock()
}

func (s *VideoTrackState) VideoTrackHandler() func(*webrtc.TrackRemote, *webrtc.RTPReceiver) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.handler
}

// reports whether at least one local track is registered
func (s *VideoTrackState) HasVideoTracks() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.tracks) > 0
}

// reports whether local or remote video is configured
func (s *VideoTrackState) WantsVideo() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.tracks) > 0 || s.handler != nil
}

// calls fn for every local track while preventing mutation
func (s *VideoTrackState) RangeVideoTracks(fn func(webrtc.TrackLocal, bool)) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	wantsRemote := s.handler != nil
	for _, track := range s.tracks {
		fn(track, wantsRemote)
	}
	return len(s.tracks) > 0
}
