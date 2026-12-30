package bitrix24

import (
	"net"
	"net/url"
	"regexp"
	"slices"
	"strings"

	"github.com/pion/webrtc/v4"

	"github.com/crossloom/crossloom/transport/rtc/internal/engine"
	"github.com/crossloom/crossloom/transport/rtc/internal/logger"
)

const siteOther = "other"

var siteShape = regexp.MustCompile(`(?:^|-)([a-z]{2}\d{2})-\d{3}(?:-|$)`)

// the peer connections' configuration on the servers the join advertised
func iceConfig(servers []webrtc.ICEServer) webrtc.Configuration {
	return webrtc.Configuration{
		ICEServers:   withoutTURNS(engine.NormaliseICEServers(servers)),
		SDPSemantics: webrtc.SDPSemanticsUnifiedPlan,
	}
}

// takes the turns: URLs out, and a server left with none
func withoutTURNS(servers []webrtc.ICEServer) []webrtc.ICEServer {
	out := make([]webrtc.ICEServer, 0, len(servers))
	for _, server := range servers {
		server.URLs = slices.DeleteFunc(slices.Clone(server.URLs), func(u string) bool {
			scheme, _, _ := strings.Cut(u, ":")
			return strings.EqualFold(scheme, "turns")
		})
		if len(server.URLs) > 0 {
			out = append(out, server)
		}
	}
	return out
}

// the host of a stun or turn URL, "" when it has none
func iceHost(u string) string {
	_, rest, _ := strings.Cut(u, ":")
	rest, _, _ = strings.Cut(rest, "?")
	if host, _, err := net.SplitHostPort(rest); err == nil {
		return host
	}
	return rest
}

// says once per attempt what kind of pair ICE connected over: the candidate's
// type, never an address
func (c *call) logPair(pc *webrtc.PeerConnection) {
	if pc.SCTP() == nil || pc.SCTP().Transport() == nil || pc.SCTP().Transport().ICETransport() == nil {
		return
	}
	pair, err := pc.SCTP().Transport().ICETransport().GetSelectedCandidatePair()
	if err != nil || pair == nil || pair.Local == nil || !c.pairLogged.CompareAndSwap(false, true) {
		return
	}
	line := engine.DirectPairLog
	if pair.Local.Typ == webrtc.ICECandidateTypeRelay {
		line = engine.RelayPairLog
	}
	logger.Infof("bitrix24: %s", line)
}

// the service's site a media server's address names, the only part of the host
// that is ever said
func siteOf(mediaServerURL string) string {
	u, err := url.Parse(mediaServerURL)
	if err != nil {
		return siteOther
	}
	label, _, _ := strings.Cut(strings.ToLower(u.Hostname()), ".")
	if m := siteShape.FindStringSubmatch(label); m != nil {
		return m[1]
	}
	return siteOther
}

// says the site at a join where it differs from the last one said
func (s *Session) noteSite(mediaServerURL string) {
	site := siteOf(mediaServerURL)
	s.siteMu.Lock()
	defer s.siteMu.Unlock()
	if site == s.site {
		return
	}
	s.site = site
	logger.Infof("bitrix24: media site %s", site)
}
