package jitsi

import (
	"encoding/json"
	"encoding/xml"
	"strconv"
	"strings"
)

// the owner Jicofo files the bridge's own sources under
const bridgeOwner = "jvb"

// what a session-initiate or a source-add says about sources
type initiateSources struct {
	Jingle struct {
		JSON     string `xml:"json-message"`
		Contents []struct {
			Sources []struct {
				SSRC  string `xml:"ssrc,attr"`
				Owner struct {
					Name string `xml:"owner,attr"`
				} `xml:"ssrc-info"`
			} `xml:"description>source"`
		} `xml:"content"`
	} `xml:"jingle"`
}

// returns the endpoint each source the stanza announces belongs to
func sourceOwners(stanza string) map[uint32]string {
	var initiate initiateSources
	if err := xml.Unmarshal([]byte(stanza), &initiate); err != nil {
		return nil
	}
	owners := make(map[uint32]string)
	for _, content := range initiate.Jingle.Contents {
		for _, source := range content.Sources {
			ssrc, err := strconv.ParseUint(source.SSRC, 10, 32)
			if err == nil && ssrc != 0 && source.Owner.Name != "" {
				owners[uint32(ssrc)] = endpointName(source.Owner.Name)
			}
		}
	}
	addJSONSourceOwners(owners, initiate.Jingle.JSON)
	return owners
}

// adds the sources of Jicofo's JSON source map
func addJSONSourceOwners(owners map[uint32]string, raw string) {
	var message struct {
		Sources map[string][]json.RawMessage `json:"sources"`
	}
	if raw == "" || json.Unmarshal([]byte(raw), &message) != nil {
		return
	}
	for owner, lists := range message.Sources {
		for _, list := range lists {
			var sources []struct {
				SSRC uint32 `json:"s"`
			}
			if json.Unmarshal(list, &sources) != nil {
				continue // a list of SSRC groups
			}
			for _, source := range sources {
				if source.SSRC != 0 {
					owners[source.SSRC] = endpointName(owner)
				}
			}
		}
	}
}

// the endpoint an owner names: Jicofo writes it bare in the JSON map and as a
// MUC JID in the XML form
func endpointName(owner string) string {
	if at := strings.LastIndex(owner, "/"); at >= 0 {
		return owner[at+1:]
	}
	return owner
}

func (s *Session) noteSources(stanza string, whole bool) {
	found := sourceOwners(stanza)
	if len(found) == 0 && !whole {
		return
	}
	merged := found
	if !whole {
		merged = make(map[uint32]string, len(found))
		if known := s.sourceOwners.Load(); known != nil {
			for ssrc, owner := range *known {
				merged[ssrc] = owner
			}
		}
		for ssrc, owner := range found {
			merged[ssrc] = owner
		}
	}
	s.sourceOwners.Store(&merged)
}

// the endpoint a source belongs to, empty when no stanza has named it
func (s *Session) ownerOf(ssrc uint32) string {
	owners := s.sourceOwners.Load()
	if owners == nil {
		return ""
	}
	return (*owners)[ssrc]
}

// reports whether ssrc is one the bridge sends on its own behalf rather than
// one it forwards from a participant
func (s *Session) isBridgeSSRC(ssrc uint32) bool {
	return s.ownerOf(ssrc) == bridgeOwner
}
