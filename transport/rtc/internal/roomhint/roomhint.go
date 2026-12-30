// package roomhint reads the hint a room link may carry for the client side
// alone
package roomhint

import "strings"

// ICE modes a hint can ask for
const (
	ICEDefault = ""
	ICEUDP     = "udp"
	ICETCP     = "tcp"
	ICEBoth    = "both"
)

const iceKey = "ice="

// s when it names an ICE mode this package knows, else ICEDefault
func Mode(s string) string {
	switch s {
	case ICEUDP, ICETCP, ICEBoth:
		return s
	}
	return ICEDefault
}

// returns the room link without its hint, and the ICE mode the hint asks for
func Split(room string) (string, string) {
	trimmed := strings.TrimSpace(room)
	for _, sep := range []string{"?", "&"} {
		at := strings.LastIndex(trimmed, sep+iceKey)
		if at < 0 {
			continue
		}
		switch mode := trimmed[at+len(sep)+len(iceKey):]; mode {
		case ICEUDP, ICETCP, ICEBoth:
			return trimmed[:at], mode
		}
	}
	return room, ICEDefault
}
