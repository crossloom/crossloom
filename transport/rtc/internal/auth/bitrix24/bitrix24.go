// package bitrix24 is the auth provider for Bitrix24 video conferences
package bitrix24

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/cookiejar"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/crossloom/crossloom/transport/rtc/internal/uuid"

	"github.com/crossloom/crossloom/transport/rtc/internal/auth"
	"github.com/crossloom/crossloom/transport/rtc/internal/protect"
)

const (
	// the Extra key with the portal's origin
	CredentialKeyOrigin = "origin"
	// the Extra key with RoleHost or RoleGuest
	CredentialKeyRole = "role"
	// the Extra key with the room id
	CredentialKeyRoom = "room"
	// the side that opens the call
	RoleHost = "host"
	// the side that joins it through the conference link
	RoleGuest = "guest"

	requestTimeout = 15 * time.Second
	bodyLimit      = 4 << 20
)

var (
	ErrConferenceGone = errors.New("bitrix24: conference gone")
	ErrNoHost         = errors.New("bitrix24: no host in the call")
	ErrPairRefused    = errors.New("bitrix24: host pair refused")
	ErrUnreachable    = errors.New("bitrix24: service unreachable")

	errStatus    = errors.New("unexpected status")
	errBadAnswer = errors.New("answer lacks what the call needs")
)

// names this process to the load balancer in every join
var instanceID = uuid.New()

type Provider struct {
	portalBase string
	slbURL     string
	client     *http.Client
	now        func() time.Time
	stall      time.Duration
	sleep      func(ctx context.Context, d time.Duration) error

	stores map[string]*guestStore // the guests kept between starts, by file

	mu     sync.Mutex
	guests map[guestKey]guestMemory // what each tunnel's guest remembers
	slots  map[guestKey]int         // each tunnel's place in the guest file
	pairs  map[pairKey]heldPair     // the host pairs held
}

func New() *Provider { return &Provider{} }

// reports which engine consumes credentials from this provider
func (*Provider) Engine() string { return "bitrix24" }

// empty: every portal has its own host, named by the room
func (*Provider) DefaultServiceURL() string { return "" }

// one Issue: its room, its client and what its errors must not say
type flight struct {
	p       *Provider
	cfg     auth.Config
	room    Room
	client  *http.Client // no cookie jar, no redirects
	secrets []string
	// says the last register was answered, and with no guest
	guestRefused bool
}

// joins the room in cfg.RoomURL: as the host when cfg.HostPair names a pair
// source, else as a guest
func (p *Provider) Issue(ctx context.Context, cfg auth.Config) (auth.Credentials, error) {
	room, err := ParseRoom(cfg.RoomURL)
	if err != nil {
		return auth.Credentials{}, err
	}
	f := p.newFlight(cfg, room)
	join := f.guest
	if cfg.HostPair != (auth.HostPair{}) {
		join = f.host
	}
	creds, err := join(ctx)
	if err != nil {
		return auth.Credentials{}, Withhold(err, f.secrets...)
	}
	return creds, nil
}

func (p *Provider) newFlight(cfg auth.Config, room Room) *flight {
	var client http.Client
	if p.client != nil {
		client = *p.client
	} else {
		resolver := cfg.Resolver
		if resolver == nil {
			resolver = protect.NewResolver(cfg.DNSServer)
		}
		client = *protect.NewHTTPClient(resolver)
	}
	client.Jar = nil
	client.Timeout = requestTimeout
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	label, _, _ := strings.Cut(room.Portal, ".")
	return &flight{p: p, cfg: cfg, room: room, client: &client, secrets: []string{room.Portal, label, room.Alias}}
}

// adds values no error of this flight may say
func (f *flight) hide(values ...string) { f.secrets = append(f.secrets, values...) }

// returns the flight's client with a fresh cookie jar
func (f *flight) withJar() (*http.Client, error) {
	jar, err := cookiejar.New(nil)
	if err != nil {
		return nil, fmt.Errorf("%w: cookie jar: %w", ErrUnreachable, err)
	}
	client := *f.client
	client.Jar = jar
	return &client, nil
}

func (f *flight) credentials(role string, joined lbAnswer) auth.Credentials {
	return auth.Credentials{
		URL:   joined.MediaServerURL,
		Token: joined.RoomData,
		Extra: map[string]string{
			CredentialKeyOrigin: f.room.Origin(),
			CredentialKeyRole:   role,
			CredentialKeyRoom:   f.room.ID(),
		},
	}
}

type reply struct {
	status  int
	header  http.Header
	cookies []*http.Cookie
	body    []byte
}

// does one request. what names the step: the URL, which can hold the session
// id, is taken out of a transport error
func send(client *http.Client, req *http.Request, what string) (reply, error) {
	return sendThrough(client, req, what, func(body io.Reader) io.Reader { return body })
}

// send that reads the answer through what through makes of it
func sendThrough(
	client *http.Client, req *http.Request, what string, through func(io.Reader) io.Reader,
) (reply, error) {
	resp, err := client.Do(req)
	if err != nil {
		var ue *url.Error
		if errors.As(err, &ue) {
			err = ue.Err
		}
		return reply{}, fmt.Errorf("%w: %s: %w", ErrUnreachable, what, err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(through(resp.Body), bodyLimit))
	if err != nil {
		return reply{}, fmt.Errorf("%w: %s: read answer: %w", ErrUnreachable, what, err)
	}
	return reply{status: resp.StatusCode, header: resp.Header, cookies: resp.Cookies(), body: body}, nil
}

// a status that is none of a step's own, under class
func badStatus(class error, what string, status int) error {
	return fmt.Errorf("%w: %s: %w %d", class, what, errStatus, status)
}
