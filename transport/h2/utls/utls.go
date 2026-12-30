// client of the h2 transport in go, with the client hello and the http/2
// frames of a browser
package utls

import (
	"context"
	"crypto/x509"
	"encoding/binary"
	"encoding/json"
	"errors"
	"net"
	"os"
	"sync"
	"time"

	tls "github.com/refraction-networking/utls"

	"github.com/crossloom/crossloom/pkg/crossloom"
	"github.com/crossloom/crossloom/transport/h2"
	"github.com/crossloom/crossloom/transport/h2/utls/profile"
	"github.com/crossloom/crossloom/transport/internal/pool"
)

func init() { h2.RegisterClient("utls", New) }

type settings struct {
	Browser   string             `json:"browser"`
	CA        string             `json:"ca"`
	Keepalive crossloom.Duration `json:"keepalive"`
	pool.Settings
}

type dialer struct {
	settings
	h2.Target
	address string
	profile *profile.Profile
	roots   *x509.CertPool
	tickets tickets
	*pool.Pool
}

func New(t h2.Target, raw json.RawMessage) (h2.Client, error) {
	d := &dialer{Target: t, address: t.Address}
	if err := crossloom.DecodeSettings(raw, &d.settings); err != nil {
		return nil, err
	}
	if d.address == "" {
		port := t.URL.Port()
		if port == "" {
			port = "443"
		}
		d.address = net.JoinHostPort(t.URL.Hostname(), port)
	}
	if err := d.Settings.Check(); err != nil {
		return nil, err
	}
	var err error
	if d.profile, err = profile.Load(d.Browser); err != nil {
		return nil, err
	}
	if d.CA != "" {
		pem, err := os.ReadFile(d.CA)
		if err != nil {
			return nil, err
		}
		d.roots = x509.NewCertPool()
		if !d.roots.AppendCertsFromPEM(pem) {
			return nil, errors.New("ca: no certificates")
		}
	}
	d.Pool = pool.New(d.Settings, d.connect)
	return d, nil
}

func (d *dialer) Request(ctx context.Context, r *h2.Request) (h2.Stream, error) {
	return d.Do(ctx, func(c pool.Conn) (pool.Stream, error) { return c.(*conn).request(ctx, r) })
}

func (d *dialer) connect(ctx context.Context) (pool.Conn, error) {
	nc, err := (&net.Dialer{KeepAlive: -1}).DialContext(ctx, "tcp", d.address)
	if err != nil {
		return nil, err
	}
	c, err := d.handshake(ctx, nc)
	if err != nil {
		nc.Close()
		return nil, err
	}
	return newConn(c, d.profile, d.URL, time.Duration(d.Keepalive))
}

func (d *dialer) handshake(ctx context.Context, nc net.Conn) (net.Conn, error) {
	session := d.tickets.take()
	hello, err := d.profile.Hello(session.length())
	if err != nil {
		return nil, err
	}
	c := tls.UClient(nc, &tls.Config{
		ServerName:         d.URL.Hostname(),
		RootCAs:            d.roots,
		ClientSessionCache: &cache{tickets: &d.tickets, session: session},
		OmitEmptyPsk:       true,
		// browsers fill records from the start
		DynamicRecordSizingDisabled: true,
	}, tls.HelloCustom)
	if err := c.ApplyPreset(hello); err != nil {
		return nil, err
	}
	if err := c.HandshakeContext(ctx); err != nil {
		return nil, err
	}
	if p := c.ConnectionState().NegotiatedProtocol; p != "h2" {
		return nil, errors.New("server does not speak http/2")
	}
	return c, nil
}

// session tickets, each used once, the newest first
type tickets struct {
	mu  sync.Mutex
	all []*session
}

type session struct {
	*tls.ClientSessionState
	ticket int
	until  time.Time
}

func (s *session) length() int {
	if s == nil {
		return 0
	}
	return s.ticket
}

const maxTickets = 8

func (t *tickets) add(cs *tls.ClientSessionState) {
	ticket, state, err := cs.ResumptionState()
	if err != nil || state == nil {
		return
	}
	until, ok := expiry(state)
	if !ok {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.all = append(t.all, &session{cs, len(ticket), until})
	if len(t.all) > maxTickets {
		t.all = t.all[1:]
	}
}

func (t *tickets) take() *session {
	t.mu.Lock()
	defer t.mu.Unlock()
	for len(t.all) > 0 {
		s := t.all[len(t.all)-1]
		t.all = t.all[:len(t.all)-1]
		// a second for the handshake to begin
		if time.Until(s.until) > time.Second {
			return s
		}
	}
	return nil
}

// when a tls 1.3 ticket expires. it is only in the encoded state: version
// first, use_by and age_add last
func expiry(s *tls.SessionState) (time.Time, bool) {
	b, err := s.Bytes()
	if err != nil || len(b) < 14 || binary.BigEndian.Uint16(b) != tls.VersionTLS13 {
		return time.Time{}, false
	}
	return time.Unix(int64(binary.BigEndian.Uint64(b[len(b)-12:])), 0), true
}

// tls.ClientSessionCache of one connection. its hello is made for this session
type cache struct {
	*tickets
	session *session
}

func (c *cache) Get(string) (*tls.ClientSessionState, bool) {
	if c.session == nil {
		return nil, false
	}
	return c.session.ClientSessionState, true
}

func (c *cache) Put(_ string, cs *tls.ClientSessionState) {
	if cs != nil {
		c.add(cs)
	}
}
