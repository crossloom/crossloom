package common

import (
	"hash/fnv"

	"github.com/crossloom/crossloom/transport/rtc/internal/roomhint"
)

// derives the per-session token that keeps two pairs sharing one SFU room from
// accepting each other's frames (concurrent e2e runs, real multi-tenant usage)
func BindingToken(channelID, roomURL string) uint32 {
	source := channelID
	if source == "" {
		source, _ = roomhint.Split(roomURL)
	}

	h := fnv.New32a()
	_, _ = h.Write([]byte(source))

	token := h.Sum32()
	if token == 0 {
		token = 1
	}

	return token
}
