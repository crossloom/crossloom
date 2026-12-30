package bitrix24

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
)

const (
	peerPrefix = "bx"
	peerDigits = 16
)

// the alias the upper layer and the logs know a member of room by
func peerName(room string) func(sid string) string {
	return func(sid string) string {
		mac := hmac.New(sha256.New, []byte(room))
		_, _ = mac.Write([]byte(sid))
		return peerPrefix + hex.EncodeToString(mac.Sum(nil))[:peerDigits]
	}
}
