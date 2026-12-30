package builtin

import (
	"github.com/crossloom/crossloom/transport/rtc/internal/engine"
	"github.com/crossloom/crossloom/transport/rtc/internal/engine/livekit"
)

// adds the livekit engine, the default for the "none" provider
func registerLivekitEngine() {
	engine.Register("livekit", livekit.New)
}
