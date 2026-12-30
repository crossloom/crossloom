package room

import (
	"encoding/hex"
	"errors"
	"slices"
	"strconv"
	"strings"
)

// a link of olcrtc
type link struct {
	provider, transport, room, key, serverKey string
	fps, batch                                int
}

const serverKeyOption = "server-key"

func parseLink(text string) (link, error) {
	l := link{fps: 60, batch: 64}
	rest, ok := strings.CutPrefix(strings.TrimSpace(text), "olcrtc://")
	provider, rest, ok1 := strings.Cut(rest, "?")
	token, rest, ok2 := strings.Cut(rest, "@")
	room, rest, ok3 := strings.Cut(rest, "#")
	if !ok || !ok1 || !ok2 || !ok3 || strings.ContainsAny(text, "\r\n") {
		return l, errors.New("link must be olcrtc://provider?transport@room#key")
	}
	l.provider, l.room = strings.TrimSpace(provider), strings.TrimSpace(room)
	l.transport = strings.TrimSpace(token)

	rest, _, _ = strings.Cut(rest, "$")
	tail := strings.Split(rest, "%")
	l.key = strings.TrimSpace(tail[0])
	options := tail[1:]
	if open, end := strings.IndexByte(token, '<'), strings.LastIndexByte(token, '>'); open >= 0 && end > open {
		l.transport = strings.TrimSpace(token[:open])
		options = append(options, strings.Split(token[open+1:end], "&")...)
	}
	// the longer name wins, and what follows the key wins over the rest
	for _, option := range slices.Backward(options) {
		name, value, _ := strings.Cut(option, "=")
		name, value = strings.ToLower(strings.TrimSpace(name)), strings.TrimSpace(value)
		n, err := strconv.Atoi(value)
		switch {
		case name == serverKeyOption:
			l.serverKey = value
		case err != nil:
		case name == "vp8-fps" || name == "fps" && !strings.Contains(token, "vp8-fps"):
			l.fps = min(max(n, 1), 120)
		case name == "vp8-batch" || name == "batch" && !strings.Contains(token, "vp8-batch"):
			l.batch = min(max(n, 1), 64)
		}
	}
	if l.provider == "" || l.transport == "" || l.room == "" || !isKey(l.key) || l.serverKey != "" && !isKey(l.serverKey) {
		return l, errors.New("link lacks a provider, transport, room or valid key")
	}
	return l, nil
}

func isKey(s string) bool {
	b, err := hex.DecodeString(s)
	return err == nil && len(b) == 32
}
