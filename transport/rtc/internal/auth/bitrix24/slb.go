// portions adapted from kulikov0/whitelist-bypass (MIT), its Bitrix24 relay

package bitrix24

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"strings"
)

// the service's load balancer, the same for every portal
const SLBJoinURL = "https://slb.bitrix24.tech/v2/join"

const stepBalancer = "load balancer"

// the load balancer join of both roles; the field order is the web client's
type lbBody struct {
	UserToken      string `json:"userToken"`
	IsOneToOne     bool   `json:"isOneToOne"`
	ClientVersion  string `json:"clientVersion"`
	ClientPlatform string `json:"clientPlatform"`
	CallType       int    `json:"callType"`
	RoomType       int    `json:"roomType"`
	InstanceID     string `json:"instanceId"`
	CallToken      string `json:"callToken"`
	Provider       string `json:"provider"`
	IsVideo        bool   `json:"isVideo"`
	CallUUID       string `json:"callUUID"`
}

func lbRequest(userToken, callToken, callUUID string) lbBody {
	return lbBody{
		UserToken: userToken, ClientVersion: "1.0.0", ClientPlatform: "web", CallType: 2, RoomType: 1,
		InstanceID: instanceID, CallToken: callToken, Provider: "Bitrix", IsVideo: true, CallUUID: callUUID,
	}
}

// what a join gives: the media server and the join data
type lbAnswer struct {
	RoomData       string `json:"roomData"`
	MediaServerURL string `json:"mediaServerUrl"`
}

func (a lbAnswer) usable() bool {
	return a.RoomData != "" && strings.HasPrefix(a.MediaServerURL, "wss://")
}

func (f *flight) join(ctx context.Context, body lbBody, mustCreate bool) (lbAnswer, int, error) {
	target := f.p.slbURL
	if target == "" {
		target = SLBJoinURL
	}
	raw, err := json.Marshal(body)
	if err != nil {
		return lbAnswer{}, 0, fmt.Errorf("%w: %s: encode: %w", ErrUnreachable, stepBalancer, err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost,
		target+"?mustCreate="+strconv.FormatBool(mustCreate), bytes.NewReader(raw))
	if err != nil {
		return lbAnswer{}, 0, fmt.Errorf("%w: build request: %w", ErrUnreachable, err)
	}
	BrowserHeaders(req.Header, f.room.Origin(), false)
	req.Header.Set("Content-Type", "text/plain;charset=UTF-8")
	req.Header.Set("Sec-Fetch-Site", "cross-site") // the balancer is another site than the portal
	got, err := send(f.client, req, stepBalancer)
	if err != nil {
		return lbAnswer{}, 0, err
	}
	var answer struct {
		Result lbAnswer `json:"result"`
	}
	// a refusal need not be JSON; an unusable 200 is told apart by the caller
	if json.Unmarshal(got.body, &answer) != nil {
		answer.Result = lbAnswer{}
	}
	f.hide(answer.Result.RoomData, answer.Result.MediaServerURL)
	return answer.Result, got.status, nil
}
