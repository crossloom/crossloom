// package vkteams implements the guest auth provider for VK Teams (Myteam)
// video call rooms
package vkteams

import (
	"bytes"
	"cmp"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/crossloom/crossloom/transport/rtc/internal/auth"
	"github.com/crossloom/crossloom/transport/rtc/internal/logger"
	"github.com/crossloom/crossloom/transport/rtc/internal/protect"
)

const (
	rapiVer        = "v150"
	fbAppKey       = "CIAPPDKGDIHBABABA" // fb.do application_key of the VK Calls SDK the Myteam web client embeds
	akesDevID      = "ic1zmlWFTdkiTnkL"  // static public client key (akes_dev_id) inlined in the page HTML
	clientName     = "webVKTeams"
	language       = "ru-RU"
	sessionTimeout = "2592000" // 30 days, the IM session
	protoVersion   = "6"       // the SDK's joinFromMultipleDevices
	capabilities   = "253F"    // the VK_TEAMS feature mask, opaque to us (spike 12.4)
	strFalse       = "false"
	schemaVersion  = "1"
	statusOK       = 20000
	codeNameNeeded = 40000 // auth/guest: name or scopes field missing
	// callLinkInfo answers by the asking guest's own scope, not by the link
	codeLinkGone   = 40300 // callLinkInfo: a link outside this guest's scope
	codeInfoDenied = 40003 // callLinkInfo: this guest's scope, not its creator; the join still works
	joinHost       = "calls.myteam.mail.ru"
	webHost        = "myteam.mail.ru"
	webPath        = "/webim/vkcalls.html"
	joinPrefix     = "https://" + joinHost + "/join/"
	fieldDeviceID  = "device_id"
	fieldURLs      = "urls"
	requestLimit   = 8 << 20
	requestWait    = 20 * time.Second
	reasonLimit    = 64
	stageGuest     = "rapi/auth/guest"
	stageStart     = "wim/aim/startSession"
	stageCallToken = "rapi/okcalls/getAuthToken"
	stageLinkInfo  = "rapi/okcalls/callLinkInfo"
	stageLogin     = "auth.anonymLogin"
	stageJoin      = "vchat.joinConversationByLink"
	contentJSON    = "application/json"
	contentForm    = "application/x-www-form-urlencoded"
	keyReqID       = "reqId"
)

// static caps blobs copied verbatim from the web client (public values, not
// secrets)
const (
	assertCaps = "094613584C7F11D18222444553540000,0946135C4C7F11D18222444553540000," +
		"0946135b4c7f11d18222444553540000,0946135E4C7F11D18222444553540000," +
		"AABC2A1AF270424598B36993C6231952,1f99494e76cbc880215d6aeab8e42268," +
		"A20C362CD4944B6EA3D1E77642201FD8,B5ED3E51C7AC4137B5926BC686E7A60D," +
		"094613504c7f11d18222444553540000,094613514c7f11d18222444553540000," +
		"094613564c7f11d18222444553540000,094613503c7f11d18222444553540000"
	interestCaps = "8eec67ce70d041009409a7c1602a5c84,094613504c7f11d18222444553540000," +
		"094613514c7f11d18222444553540000,094613564c7f11d18222444553540000"
	events = "myInfo,presence,buddylist,typing,hiddenChat,hist,mchat,sentIM,imState,dataIM,offlineIM," +
		"userAddedToBuddyList,service,lifestream,apps,permitDeny,diff,webrtcMsg"
	presence = "aimId,displayId,friendly,friendlyName,state,userType,statusMsg,statusTime,ssl,mute," +
		"counterEnabled,abContactName,abPhoneNumber,abPhones,official,quiet,autoAddition," +
		"largeIconId,nick,userState"
	// the one form value the browser percent-encodes beside a/userSn
	subscriptions = `[{"type":"status"}]`
)

// static validation and transport errors; wrapped with context at call sites
var (
	ErrRoomURLRequired   = errors.New("vkteams: room url required")
	ErrRoomRef           = errors.New("vkteams: room link is not a vkteams calls link")
	ErrTokenUnsupported  = errors.New("vkteams: account token is not supported for guest issue")
	ErrNameRequired      = errors.New("vkteams: guest name required")
	ErrLinkForbidden     = errors.New("vkteams: call link outside the guest's scope")
	ErrLinkInfoForbidden = errors.New("vkteams: call link info forbidden")
	ErrAPIRejected       = errors.New("vkteams: api rejected the request")
	ErrIncompleteReply   = errors.New("vkteams: incomplete reply")
	ErrBadStatus         = errors.New("vkteams: http status")
	ErrInvalidEndpoint   = errors.New("vkteams: invalid signaling endpoint")
	ErrEndpointUserInfo  = errors.New("vkteams: signaling endpoint must not carry userinfo or port")
	ErrEndpointToken     = errors.New("vkteams: endpoint token mismatch")
	ErrMissingClientType = errors.New("vkteams: missing client_type")
	ErrInvalidDeviceIdx  = errors.New("vkteams: invalid device_idx")
	ErrICEServers        = errors.New("vkteams: ice servers")
	ErrLinkUnknown       = errors.New("vkteams: the link is unknown")
	ErrGuestsRefused     = errors.New("vkteams: guests refused")
)

// fb.do error codes the join reads: 1114 answers a link VK does not know, 960 a
// guest VK refuses (VK Calls, 2026-12-02)
const (
	codeLinkUnknown   = 1114
	codeGuestsRefused = 960
)

// ordinary first names
var guestNames = []string{
	"Александр", "Алексей", "Андрей", "Антон", "Борис", "Вадим", "Василий", "Виктор",
	"Владимир", "Глеб", "Григорий", "Даниил", "Денис", "Дмитрий", "Евгений", "Егор",
	"Иван", "Игорь", "Илья", "Кирилл", "Константин", "Максим", "Михаил", "Никита",
	"Николай", "Олег", "Павел", "Роман", "Сергей", "Степан", "Тимур", "Юрий",
	"Алина", "Анастасия", "Анна", "Валерия", "Вера", "Виктория", "Дарья", "Екатерина",
	"Елена", "Ирина", "Ксения", "Марина", "Мария", "Наталья", "Ольга", "Полина",
	"Светлана", "Софья", "Татьяна", "Юлия",
}

// credential keys of the v1 Extra contract the vkcalls provider defines
const (
	KeySchema         = "vkcalls_schema"
	KeyRoomURL        = "room_url"
	KeyICEServers     = "ice_servers"
	KeyParticipantID  = "participant_id"
	KeyConversationID = "conversation_id"
	KeyPeerIDHint     = "peer_id_hint"
	KeyDeviceIdx      = "device_idx"
	KeyClientType     = "client_type"
	KeyP2PForbidden   = "p2p_forbidden"
)

// issues guest credentials for VK Teams call rooms
type Provider struct {
	APIBase string
	FBBase  string
}

func New() Provider {
	return Provider{APIBase: "https://u.myteam.vmailru.net", FBBase: "https://calls.okcdn.ru"}
}

func (Provider) Engine() string { return "vkteams" }

// empty: a room link is mandatory for VK Teams
func (Provider) DefaultServiceURL() string { return "" }

// the step 1 answer: the fresh guest and its Mail.ru ID token
type guestIdentity struct {
	SN    string
	Token string
}

// runs the guest chain for cfg.RoomURL. Each call is a new guest identity with
// a first name of its own (guestName)
func (p Provider) Issue(ctx context.Context, cfg auth.Config) (auth.Credentials, error) {
	if cfg.RoomURL == "" {
		return auth.Credentials{}, ErrRoomURLRequired
	}
	if cfg.Token != "" {
		return auth.Credentials{}, ErrTokenUnsupported
	}
	hash, link, err := parseRoom(cfg.RoomURL)
	if err != nil {
		return auth.Credentials{}, err
	}
	client := protect.NewHTTPClient(cfg.Resolver)
	defer client.CloseIdleConnections()
	ctx, cancel := context.WithTimeout(ctx, requestWait)
	defer cancel()

	guest, err := p.guestAuth(ctx, client, guestName(), hash)
	if err != nil {
		return auth.Credentials{}, err
	}
	aimsID, err := p.startSession(ctx, client, guest)
	if err != nil {
		return auth.Credentials{}, err
	}
	okToken, err := p.callToken(ctx, client, aimsID)
	if err != nil {
		return auth.Credentials{}, err
	}
	// 40003 is what a guest scoped to this link always reads unless it made the
	// room
	convID, linkErr := p.linkInfo(ctx, client, aimsID, hash)
	if linkErr != nil {
		if !errors.Is(linkErr, ErrLinkInfoForbidden) {
			return auth.Credentials{}, linkErr
		}
		logger.Debugf("vkteams: %v", linkErr)
	}
	session, externalID, err := p.anonymLogin(ctx, client, okToken, guest.SN)
	if err != nil {
		return auth.Credentials{}, err
	}
	join, err := p.joinByLink(ctx, client, okToken, session, hash)
	if err != nil {
		return auth.Credentials{}, err
	}
	return credentialsFromJoin(link, externalID, convID, join)
}

type rapiEnvelope struct {
	Status struct {
		Code   int    `json:"code"`
		Reason string `json:"reason"`
	} `json:"status"`
	Results json.RawMessage `json:"results"`
}

// runs step 1: the fresh guest identity scoped to the link
func (p Provider) guestAuth(ctx context.Context, client *http.Client, name, hash string) (guestIdentity, error) {
	var guest guestIdentity
	body, err := json.Marshal(map[string]any{
		keyReqID: reqID(),
		"params": map[string]any{
			"name":   name,
			"scopes": []string{"calls/" + hash},
		},
	})
	if err != nil {
		return guest, fmt.Errorf("vkteams: %s: %w", stageGuest, err)
	}
	env, err := p.rapiPost(ctx, client, stageGuest, body)
	if err != nil {
		return guest, err
	}
	if err := rapiStatus(env, stageGuest, map[int]error{codeNameNeeded: ErrNameRequired}); err != nil {
		return guest, err
	}
	var results struct {
		SN    string `json:"sn"`
		Token string `json:"token"`
	}
	if decodeErr := json.Unmarshal(env.Results, &results); decodeErr != nil || results.SN == "" || results.Token == "" {
		return guest, fmt.Errorf("%w: %s: no sn or token", ErrIncompleteReply, stageGuest)
	}
	return guestIdentity{SN: results.SN, Token: results.Token}, nil
}

// runs step 2: the ICQ/BOS IM session that carries the aimsid
func (p Provider) startSession(ctx context.Context, client *http.Client, guest guestIdentity) (string, error) {
	form := strings.Join([]string{
		"ts=" + strconv.FormatInt(time.Now().Unix(), 10),
		"a=" + url.QueryEscape(guest.Token),
		"userSn=" + url.QueryEscape(guest.SN),
		"k=" + akesDevID,
		"view=online",
		"clientName=" + clientName,
		"language=" + language,
		"deviceId=" + randomToken(16),
		"sessionTimeout=" + sessionTimeout,
		"assertCaps=" + assertCaps,
		"interestCaps=" + interestCaps,
		"subscriptions=" + url.QueryEscape(subscriptions),
		"events=" + events,
		"includePresenceFields=" + presence,
	}, "&")
	req, reqErr := http.NewRequestWithContext(
		ctx, http.MethodPost, p.apiBase()+"/api/"+rapiVer+"/"+stageStart, strings.NewReader(form))
	if reqErr != nil {
		return "", fmt.Errorf("vkteams: %s: %w", stageStart, reqErr)
	}
	req.Header.Set("Content-Type", contentForm)
	body, err := readBody(ctx, client, req, stageStart)
	if err != nil {
		return "", err
	}
	var reply struct {
		Response struct {
			Data struct {
				AimSID string `json:"aimsid"`
			} `json:"data"`
		} `json:"response"`
	}
	if unmarshalErr := json.Unmarshal(body, &reply); unmarshalErr != nil || reply.Response.Data.AimSID == "" {
		return "", fmt.Errorf("%w: %s: no aimsid", ErrIncompleteReply, stageStart)
	}
	return reply.Response.Data.AimSID, nil
}

// runs step 3: the okcalls token the fb.do calls spend as anonymToken
func (p Provider) callToken(ctx context.Context, client *http.Client, aimsID string) (string, error) {
	body, err := json.Marshal(map[string]any{keyReqID: reqID(), "aimsid": aimsID})
	if err != nil {
		return "", fmt.Errorf("vkteams: %s: %w", stageCallToken, err)
	}
	env, err := p.rapiPost(ctx, client, stageCallToken, body)
	if err != nil {
		return "", err
	}
	if err := rapiStatus(env, stageCallToken, nil); err != nil {
		return "", err
	}
	var results struct {
		Token string `json:"token"`
	}
	if decodeErr := json.Unmarshal(env.Results, &results); decodeErr != nil || results.Token == "" {
		return "", fmt.Errorf("%w: %s: no token", ErrIncompleteReply, stageCallToken)
	}
	return results.Token, nil
}

// runs step 4, the web client's link check
func (p Provider) linkInfo(ctx context.Context, client *http.Client, aimsID, hash string) (string, error) {
	body, err := json.Marshal(map[string]any{
		keyReqID: reqID(),
		"aimsid": aimsID,
		"params": map[string]any{"joinLink": hash},
	})
	if err != nil {
		return "", fmt.Errorf("vkteams: %s: %w", stageLinkInfo, err)
	}
	env, err := p.rapiPost(ctx, client, stageLinkInfo, body)
	if err != nil {
		return "", err
	}
	err = rapiStatus(env, stageLinkInfo, map[int]error{
		codeLinkGone:   ErrLinkForbidden,
		codeInfoDenied: ErrLinkInfoForbidden,
	})
	if err != nil {
		return "", err
	}
	var results struct {
		ID string `json:"id"`
	}
	if decodeErr := json.Unmarshal(env.Results, &results); decodeErr != nil {
		return "", fmt.Errorf("%w: %s: no id", ErrIncompleteReply, stageLinkInfo)
	}
	return results.ID, nil
}

// runs step 5: the SDK anonymous login on fb.do
func (p Provider) anonymLogin(
	ctx context.Context, client *http.Client, okToken, sn string,
) (string, string, error) {
	sessionData, marshalErr := json.Marshal(map[string]any{
		"version": 3, fieldDeviceID: uuidV4(),
		"client_version": 1.1, "client_type": "SDK_JS", "auth_token": okToken,
	})
	if marshalErr != nil {
		return "", "", fmt.Errorf("vkteams: %s: %w", stageLogin, marshalErr)
	}
	var reply struct {
		UID            json.Number `json:"uid"`
		SessionKey     string      `json:"session_key"`
		ExternalUserID string      `json:"external_user_id"`
	}
	form := url.Values{}
	form.Set("session_data", string(sessionData))
	if fbErr := p.fbPost(ctx, client, stageLogin, form, &reply); fbErr != nil {
		return "", "", fbErr
	}
	if reply.SessionKey == "" {
		return "", "", fmt.Errorf("%w: %s: no session_key", ErrIncompleteReply, stageLogin)
	}
	if reply.ExternalUserID == "" {
		reply.ExternalUserID = sn // the reply names the guest; the sn is that identity
	}
	return reply.SessionKey, reply.ExternalUserID, nil
}

// the step 6 answer, the v1 join shape the vkcalls provider already maps onto
// credentials
type joinReply struct {
	Endpoint   string `json:"endpoint"`
	WTEndpoint string `json:"wt_endpoint"`
	Token      string `json:"token"`
	ID         string `json:"id"`
	DeviceIdx  any    `json:"device_idx"`
	ClientType string `json:"client_type"`
	P2PForbid  *bool  `json:"p2p_forbidden"`
	StunServer any    `json:"stun_server"`
	TurnServer any    `json:"turn_server"`
}

// runs step 6: the join that mints the WS endpoint and token
func (p Provider) joinByLink(
	ctx context.Context, client *http.Client, okToken, sessionKey, hash string,
) (joinReply, error) {
	var join joinReply
	form := url.Values{}
	form.Set("joinLink", hash)
	form.Set("isVideo", strFalse)
	form.Set("protocolVersion", protoVersion)
	form.Set("capabilities", capabilities)
	form.Set("anonymToken", okToken)
	form.Set("session_key", sessionKey)
	if fbErr := p.fbPost(ctx, client, stageJoin, form, &join); fbErr != nil {
		return join, fbErr
	}
	return join, nil
}

// sends one rapi request with its JSON body and returns the envelope; the
// caller judges the status code at its own stage
func (p Provider) rapiPost(
	ctx context.Context, client *http.Client, path string, payload []byte,
) (rapiEnvelope, error) {
	var env rapiEnvelope
	req, reqErr := http.NewRequestWithContext(
		ctx, http.MethodPost, p.apiBase()+"/api/"+rapiVer+"/"+path, bytes.NewReader(payload))
	if reqErr != nil {
		return env, fmt.Errorf("vkteams: %s: %w", path, reqErr)
	}
	req.Header.Set("Content-Type", contentJSON)
	body, err := readBody(ctx, client, req, path)
	if err != nil {
		return env, err
	}
	if unmarshalErr := json.Unmarshal(body, &env); unmarshalErr != nil {
		return env, fmt.Errorf("%w: %s: invalid json", ErrIncompleteReply, path)
	}
	return env, nil
}

func rapiStatus(env rapiEnvelope, stage string, mapped map[int]error) error {
	if env.Status.Code == statusOK {
		return nil
	}
	sentinel, ok := mapped[env.Status.Code]
	if !ok {
		sentinel = ErrAPIRejected
	}
	return &refusalError{sentinel: sentinel, stage: stage, code: env.Status.Code, note: plainReason(env.Status.Reason)}
}

// a join VK refused: at a rapi step (its status code) or at fb.do (its
// error_code)
type refusalError struct {
	sentinel error
	stage    string
	code     int
	note     string
	fb       bool
}

func (e *refusalError) Error() string {
	if e.fb {
		return fmt.Sprintf("%v: %s answered fb.do error %d", e.sentinel, e.stage, e.code)
	}
	return strings.TrimSpace(fmt.Sprintf("%v: %s answered %d %s", e.sentinel, e.stage, e.code, e.note))
}

func (e *refusalError) Unwrap() error { return e.sentinel }

func fbRefusal(method string, code int) *refusalError {
	sentinel := ErrAPIRejected
	switch code {
	case codeLinkUnknown:
		sentinel = ErrLinkUnknown
	case codeGuestsRefused:
		sentinel = ErrGuestsRefused
	}
	return &refusalError{sentinel: sentinel, stage: method, code: code, fb: true}
}

// posts one form-encoded fb.do method and decodes the JSON answer
func (p Provider) fbPost(ctx context.Context, client *http.Client, method string, form url.Values, out any) error {
	form.Set("method", method)
	form.Set("format", "JSON")
	form.Set("application_key", fbAppKey)
	req, reqErr := http.NewRequestWithContext(
		ctx, http.MethodPost, p.fbBase()+"/fb.do", strings.NewReader(form.Encode()))
	if reqErr != nil {
		return fmt.Errorf("vkteams: %s: %w", method, reqErr)
	}
	req.Header.Set("Content-Type", contentForm)
	body, err := readBody(ctx, client, req, method)
	if err != nil {
		return err
	}
	// an fb.do error answers 200 with error_code (and error_msg, which is never
	// read: the service writes it)
	var fbErr struct {
		Code int `json:"error_code"`
	}
	if json.Unmarshal(body, &fbErr) == nil && fbErr.Code != 0 {
		return fbRefusal(method, fbErr.Code)
	}
	if unmarshalErr := json.Unmarshal(body, out); unmarshalErr != nil {
		return fmt.Errorf("%w: %s: invalid json", ErrIncompleteReply, method)
	}
	return nil
}

func readBody(_ context.Context, client *http.Client, req *http.Request, stage string) ([]byte, error) {
	resp, doErr := client.Do(req)
	if doErr != nil {
		return nil, fmt.Errorf("vkteams: %s: %w", stage, doErr)
	}
	defer func() { _ = resp.Body.Close() }()
	body, readErr := io.ReadAll(io.LimitReader(resp.Body, requestLimit))
	if readErr != nil {
		return nil, fmt.Errorf("vkteams: %s: %w", stage, readErr)
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("%w: %s answered %d", ErrBadStatus, stage, resp.StatusCode)
	}
	return body, nil
}

// applies the v1 validations to the join answer and builds the credentials
// (vkcalls spec section 7.2)
func credentialsFromJoin(link, externalID, convID string, join joinReply) (auth.Credentials, error) {
	if join.Endpoint == "" || join.Token == "" {
		return auth.Credentials{}, fmt.Errorf("%w: %s: no endpoint or token", ErrIncompleteReply, stageJoin)
	}
	u, err := url.Parse(join.Endpoint)
	if err != nil || u.Scheme != "wss" || !strings.HasSuffix(u.Host, ".okcdn.ru") {
		return auth.Credentials{}, ErrInvalidEndpoint
	}
	if u.User != nil || u.Port() != "" {
		return auth.Credentials{}, ErrEndpointUserInfo
	}
	if q := u.Query().Get("token"); q != "" && q != join.Token {
		return auth.Credentials{}, ErrEndpointToken
	}
	if join.ClientType == "" {
		return auth.Credentials{}, ErrMissingClientType
	}
	p2pValue := "true" // absent or invalid forbids DIRECT (spec 7.2)
	if join.P2PForbid != nil {
		p2pValue = strconv.FormatBool(*join.P2PForbid)
	}
	deviceIdxStr, ok := decimalOf(join.DeviceIdx)
	if !ok {
		return auth.Credentials{}, ErrInvalidDeviceIdx
	}
	ice, err := iceServersJSON(join.StunServer, join.TurnServer)
	if err != nil {
		return auth.Credentials{}, err
	}
	extra := map[string]string{
		KeySchema:         schemaVersion,
		KeyRoomURL:        link,
		KeyICEServers:     ice,
		KeyParticipantID:  externalID,
		KeyConversationID: cmp.Or(convID, join.ID),
		KeyDeviceIdx:      deviceIdxStr,
		KeyClientType:     join.ClientType,
		KeyP2PForbidden:   p2pValue,
	}
	if hint := u.Query().Get("peerId"); hint != "" {
		extra[KeyPeerIDHint] = hint
	}
	return auth.Credentials{URL: join.Endpoint, Token: join.Token, Extra: extra}, nil
}

func (p Provider) apiBase() string {
	if p.APIBase != "" {
		return p.APIBase
	}
	return "https://u.myteam.vmailru.net"
}

func (p Provider) fbBase() string {
	if p.FBBase != "" {
		return p.FBBase
	}
	return "https://calls.okcdn.ru"
}

// renders the stun/turn servers of the join as the ice_servers document the
// engine decodes
func iceServersJSON(stun, turn any) (string, error) {
	servers := []map[string]any{}
	if stun != nil {
		if stunURLs := urlsOf(stun); len(stunURLs) > 0 {
			servers = append(servers, map[string]any{fieldURLs: stunURLs})
		}
	}
	if turn != nil {
		m := map[string]any{}
		if turnURLs := urlsOf(turn); len(turnURLs) > 0 {
			m[fieldURLs] = turnURLs
		}
		if username, credential := credsOf(turn); username != "" {
			m["username"] = username
			m["credential"] = credential
		}
		if len(m) > 0 {
			servers = append(servers, m)
		}
	}
	b, err := json.Marshal(servers)
	if err != nil {
		return "", fmt.Errorf("%w: %w", ErrICEServers, err)
	}
	return string(b), nil
}

func urlsOf(server any) []string {
	m, ok := server.(map[string]any)
	if !ok {
		return nil
	}
	switch urls := m[fieldURLs].(type) {
	case string:
		return []string{urls}
	case []any:
		out := make([]string, 0, len(urls))
		for _, v := range urls {
			if s, ok := v.(string); ok && s != "" {
				out = append(out, s)
			}
		}
		return out
	}
	return nil
}

func credsOf(server any) (string, string) {
	m, ok := server.(map[string]any)
	if !ok {
		return "", ""
	}
	username, _ := m["username"].(string)
	credential, _ := m["credential"].(string)
	return username, credential
}

func decimalOf(v any) (string, bool) {
	switch t := v.(type) {
	case nil:
		return "", true // device_idx is optional; empty stays empty
	case json.Number:
		if t.String() == "" || strings.Trim(t.String(), "0123456789") != "" {
			return "", false
		}
		return t.String(), true
	case string:
		if strings.Trim(t, "0123456789") != "" {
			return "", false
		}
		return t, true
	case float64:
		if t != float64(int64(t)) || t < 0 {
			return "", false
		}
		return strconv.FormatInt(int64(t), 10), true
	}
	return "", false
}

// accepts the three link shapes the service hands out
func parseRoom(raw string) (string, string, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return "", "", ErrRoomURLRequired
	}
	// no error here quotes the input or wraps url.Parse's (which quotes it): a
	// malformed room is still a room credential
	if !strings.ContainsAny(raw, "/:.") {
		if !validHash(raw) {
			return "", "", ErrRoomRef
		}
		return raw, joinPrefix + raw, nil
	}
	u, err := url.Parse(raw)
	if err != nil {
		return "", "", ErrRoomRef
	}
	if u.Scheme != "https" || u.User != nil || u.Port() != "" {
		return "", "", ErrRoomRef
	}
	switch u.Host {
	case joinHost:
		return parseJoinPath(u)
	case webHost:
		return parseWebQuery(u)
	default:
		return "", "", ErrRoomRef
	}
}

// reads the /join/<hash> invite: no query, no fragment, one hash segment
func parseJoinPath(u *url.URL) (string, string, error) {
	parts := strings.Split(strings.Trim(u.Path, "/"), "/")
	if len(parts) != 2 || parts[0] != "join" || !validHash(parts[1]) || u.RawQuery != "" || u.Fragment != "" {
		return "", "", ErrRoomRef
	}
	return parts[1], joinPrefix + parts[1], nil
}

// reads the web client page link: the call_id query names the room, the saas=1
// form included
func parseWebQuery(u *url.URL) (string, string, error) {
	if u.Path != webPath || u.Fragment != "" {
		return "", "", ErrRoomRef
	}
	hash := u.Query().Get("call_id")
	if !validHash(hash) {
		return "", "", ErrRoomRef
	}
	return hash, joinPrefix + hash, nil
}

// says whether s is a room hash: 6-128 url-safe characters
func validHash(s string) bool {
	if len(s) < 6 || len(s) > 128 {
		return false
	}
	for _, r := range s {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '-', r == '_':
		default:
			return false
		}
	}
	return true
}

func reqID() string {
	return randomToken(4) + "-" + strconv.FormatInt(time.Now().Unix(), 10)
}

// returns a hex string of n bytes for device/session uniqueness
func randomToken(n int) string {
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		now := time.Now().UnixNano()
		for i := range b {
			b[i%len(b)] = byte(now >> (uint(i%8) * 8))
		}
	}
	return hex.EncodeToString(b)
}

// the service's reason phrase when it is plain words ("Method forbidden"),
// bounded
func plainReason(s string) string {
	if len(s) > reasonLimit {
		return ""
	}
	for _, r := range s {
		if r != ' ' && (r < 'a' || r > 'z') && (r < 'A' || r > 'Z') {
			return ""
		}
	}
	return s
}

// draws an ordinary first name for one guest identity
func guestName() string {
	n, err := rand.Int(rand.Reader, big.NewInt(int64(len(guestNames))))
	if err != nil {
		return guestNames[0]
	}
	return guestNames[n.Int64()]
}

// a lowercase random UUID, the shape of the SDK's device_id
// (crypto.randomUUID() in the web client's bundle, read 2026-12-18)
func uuidV4() string {
	b := make([]byte, 16)
	_, _ = rand.Read(b) // never fails: crypto/rand.Read crashes the process instead
	b[6] = b[6]&0x0f | 0x40
	b[8] = b[8]&0x3f | 0x80
	h := hex.EncodeToString(b)
	return h[:8] + "-" + h[8:12] + "-" + h[12:16] + "-" + h[16:20] + "-" + h[20:32]
}
