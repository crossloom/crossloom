package engine

import (
	"errors"
	"net"
	"net/url"
	"strconv"
	"strings"

	"github.com/pion/webrtc/v4"
)

// ICE URL schemes and TURN transports per RFC 7064 / RFC 7065
const (
	schemeSTUN  = "stun"
	schemeSTUNS = "stuns"
	schemeTURN  = "turn"
	schemeTURNS = "turns"

	transportUDP = "udp"
	transportTCP = "tcp"

	// default ports pion's stun.ParseURI substitutes when a URL has no port at
	// all (3478 for stun/turn, 5349 for the TLS variants)
	defaultPortSTUN = "3478"
	defaultPortTLS  = "5349"
)

// rewrites ICE server URLs into the canonical scheme:host:port?transport=proto
// form pion accepts, preserving as many entries as possible
func NormaliseICEServers(in []webrtc.ICEServer) []webrtc.ICEServer {
	out := make([]webrtc.ICEServer, 0, len(in))
	for _, srv := range in {
		turnOK := hasPionTURNCredentials(srv)
		urls := make([]string, 0, len(srv.URLs))
		for _, raw := range srv.URLs {
			u, ok := normaliseICEServerURL(raw)
			if !ok {
				continue
			}
			if !turnOK && isTURNURL(u) {
				continue
			}
			urls = append(urls, u)
		}
		if len(urls) == 0 {
			continue
		}
		srv.URLs = urls
		out = append(out, srv)
	}
	return out
}

// reports whether a server carries credentials that pion's ICEServer.urls()
// accepts for turn/turns URLs with the password credential type (the only type
// Jitsi XEP-0215 discovery produces)
func hasPionTURNCredentials(srv webrtc.ICEServer) bool {
	if srv.Username == "" || srv.Credential == nil {
		return false
	}
	password, ok := srv.Credential.(string)
	return ok && password != ""
}

// reports whether a normalised ICE URL uses the turn or turns scheme
func isTURNURL(u string) bool {
	return strings.HasPrefix(u, schemeTURN+":") || strings.HasPrefix(u, schemeTURNS+":")
}

func normaliseICEServerURL(raw string) (string, bool) {
	parts, err := url.Parse(strings.TrimSpace(raw))
	if err != nil || parts.Opaque == "" {
		// includes "scheme://host" authority forms: RFC 7064/7065 URLs are
		// opaque, and pion rejects authority-style variants too
		return "", false
	}
	scheme := strings.ToLower(parts.Scheme)
	defaultPort, ok := iceDefaultPort(scheme)
	if !ok {
		return "", false
	}
	hostport, ok := joinICEHostPort(parts.Opaque, defaultPort)
	if !ok {
		return "", false
	}
	normalised := scheme + ":" + hostport
	if transport, keep := iceTransport(scheme, parts.RawQuery); keep {
		normalised += "?transport=" + transport
	}
	return normalised, true
}

// returns the default port for an ICE URL scheme and whether the scheme names
// an ICE server at all
func iceDefaultPort(scheme string) (string, bool) {
	switch scheme {
	case schemeSTUN, schemeTURN:
		return defaultPortSTUN, true
	case schemeSTUNS, schemeTURNS:
		return defaultPortTLS, true
	default:
		return "", false
	}
}

// canonicalises the opaque host[:port] part of an ICE URL, substituting
// defaultPort when the port is missing ("host", "[::1]") or empty ("host:")
func joinICEHostPort(hostport, defaultPort string) (string, bool) {
	host, port, err := net.SplitHostPort(hostport)
	if err != nil {
		var addrErr *net.AddrError
		if !errors.As(err, &addrErr) || addrErr.Err != "missing port in address" {
			return "", false
		}
		host = strings.TrimSuffix(strings.TrimPrefix(hostport, "["), "]")
	}
	if host == "" {
		return "", false
	}
	if port == "" {
		port = defaultPort
	}
	if n, atoiErr := strconv.Atoi(port); atoiErr != nil || n < 1 || n > 65535 {
		return "", false
	}
	return net.JoinHostPort(host, port), true
}

// extracts a usable transport query value for turn/turns URLs. stun/stuns URLs
// never carry a transport (pion rejects any query on them)
func iceTransport(scheme, rawQuery string) (string, bool) {
	if scheme != schemeTURN && scheme != schemeTURNS {
		return "", false
	}
	values, err := url.ParseQuery(rawQuery)
	if err != nil {
		return "", false
	}
	switch transport := strings.ToLower(values.Get("transport")); transport {
	case transportUDP, transportTCP:
		return transport, true
	default:
		return "", false
	}
}

// the host, lowercased, and the port of a turn: or turns: URL
func TURNURLHostPort(u string) (string, string) {
	scheme, rest, ok := strings.Cut(u, ":")
	if !ok || (!strings.EqualFold(scheme, schemeTURN) && !strings.EqualFold(scheme, schemeTURNS)) {
		return "", ""
	}
	rest, _, _ = strings.Cut(rest, "?")
	host, port, err := net.SplitHostPort(rest)
	if err != nil {
		return strings.ToLower(rest), ""
	}
	return strings.ToLower(host), port
}
