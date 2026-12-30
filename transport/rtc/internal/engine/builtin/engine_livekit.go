package builtin

import (
	"github.com/crossloom/crossloom/transport/rtc/internal/engine"
	"github.com/crossloom/crossloom/transport/rtc/internal/engine/livekit"
)

// adds the livekit engine: the default for the "none" provider, and the engine
// the wbstream provider reports
func registerLivekitEngine() {
	engine.Register("livekit", livekit.New)
}
