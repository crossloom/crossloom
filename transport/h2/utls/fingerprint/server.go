package main

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/binary"
	"encoding/pem"
	"fmt"
	"io"
	"math/big"
	"net"
	"os"
	"slices"
	"strings"
	"sync"
	"time"

	"golang.org/x/net/http2"
	"golang.org/x/net/http2/hpack"

	"github.com/crossloom/crossloom/transport/h2/utls/profile"
)

const (
	// connections to look at
	wanted = 16
	// size of the answer to /stream, enough for some window updates
	download = 24 << 20

	page = `<!doctype html><title>x</title><script>
(async () => {
  const r = await fetch('/stream', {method: 'POST', body: new Uint8Array(70000),
    headers: {'content-type': 'application/octet-stream'}})
  await r.arrayBuffer()
  try { await fetch('/done') } catch (e) {}
  setTimeout(() => location.reload(), 100)
})()
</script>`
)

type server struct {
	ln     net.Listener
	url    string
	config *tls.Config
	last   string // the server closes the connection after this request
	enough chan struct{}

	mu    sync.Mutex
	conns []*record
	// the ech payload of firefox depends on the length of the ticket. the
	// base is between these
	low, high int
	accepted  int
	old       *profile.Profile
}

// what was seen on a connection
type record struct {
	hello    []byte
	settings []profile.Setting
	window   uint32
	stream   uint32 // update sent with the headers
	priority http2.PriorityParam
	headers  [][2]string
	chunk    int
	// smallest updates while receiving
	windowUpdate, streamUpdate uint32
}

func newServer(ca, browser, last string) (*server, error) {
	cert, err := makeCert(ca)
	if err != nil {
		return nil, err
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	_, port, _ := net.SplitHostPort(ln.Addr().String())
	s := &server{
		ln: ln, url: "https://" + host + ":" + port + "/", last: last,
		config: &tls.Config{Certificates: []tls.Certificate{*cert}, NextProtos: []string{"h2"}},
		enough: make(chan struct{}), high: 1 << 16,
	}
	s.config.SetSessionTicketKeys([][32]byte{{1}})
	s.old, _ = profile.Load(browser)
	return s, nil
}

func makeCert(caFile string) (*tls.Certificate, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, err
	}
	ca := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "fingerprint"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(24 * time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, ca, ca, &key.PublicKey, key)
	if err != nil {
		return nil, err
	}
	if err := os.WriteFile(caFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600); err != nil {
		return nil, err
	}
	leafKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, err
	}
	leaf := &x509.Certificate{
		SerialNumber: big.NewInt(2), Subject: pkix.Name{CommonName: host}, DNSNames: []string{host},
		NotBefore: ca.NotBefore, NotAfter: ca.NotAfter,
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err = x509.CreateCertificate(rand.Reader, leaf, ca, &leafKey.PublicKey, key)
	return &tls.Certificate{Certificate: [][]byte{der}, PrivateKey: leafKey}, err
}

func (s *server) seen() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.conns)
}

func (s *server) serve() {
	for {
		c, err := s.ln.Accept()
		if err != nil {
			return
		}
		go func() {
			defer c.Close()
			_ = c.SetDeadline(time.Now().Add(20 * time.Second))
			r := &record{}
			// a browser opens some connections in vain
			if s.connection(c, r) != nil || r.headers == nil {
				return
			}
			s.mu.Lock()
			defer s.mu.Unlock()
			s.conns = append(s.conns, r)
			if len(s.conns) == wanted {
				close(s.enough)
			}
		}()
	}
}

// keeps the first record, the client hello
type tap struct {
	net.Conn
	buf []byte
}

func (t *tap) Read(p []byte) (int, error) {
	n, err := t.Conn.Read(p)
	if len(t.buf) < 1<<14 {
		t.buf = append(t.buf, p[:n]...)
	}
	return n, err
}

func (s *server) connection(nc net.Conn, r *record) error {
	t := &tap{Conn: nc}
	cfg := s.config.Clone()
	// sometimes no ticket, so that there are new sessions too
	s.mu.Lock()
	s.accepted++
	cfg.SessionTicketsDisabled = s.accepted%4 == 0
	s.mu.Unlock()
	cfg.WrapSession = func(cs tls.ConnectionState, ss *tls.SessionState) ([]byte, error) {
		b, err := s.config.EncryptTicket(cs, ss)
		pad := s.nextTicket() - len(b) - 1
		pad = min(max(pad, 0), 255)
		return append(append(b, make([]byte, pad)...), byte(pad)), err
	}
	cfg.UnwrapSession = func(id []byte, cs tls.ConnectionState) (*tls.SessionState, error) {
		pad := 0
		if len(id) > 0 {
			pad = int(id[len(id)-1]) + 1
		}
		if pad == 0 || pad > len(id) {
			return nil, nil
		}
		return s.config.DecryptTicket(id[:len(id)-pad], cs)
	}
	cfg.GetConfigForClient = func(*tls.ClientHelloInfo) (*tls.Config, error) {
		r.hello = t.buf[5 : 5+binary.BigEndian.Uint16(t.buf[3:])]
		s.measureECH(r.hello)
		return nil, nil
	}
	c := tls.Server(t, cfg)
	if err := c.Handshake(); err != nil {
		return err
	}
	preface := make([]byte, len(http2.ClientPreface))
	if _, err := io.ReadFull(c, preface); err != nil {
		return err
	}
	return (&http2Conn{server: s, record: r, Conn: c, f: http2.NewFramer(c, c),
		win: 65535, wins: map[uint32]int{}, initial: 65535}).run()
}

type http2Conn struct {
	*server
	*record
	*tls.Conn
	f       *http2.Framer
	win     int
	wins    map[uint32]int
	initial int
	big     uint32 // stream being downloaded
	left    int
}

func (h *http2Conn) run() error {
	dec := hpack.NewDecoder(65536, nil)
	_ = h.f.WriteSettings(http2.Setting{ID: http2.SettingInitialWindowSize, Val: 1 << 20})
	paths := map[uint32]string{}
	for {
		f, err := h.f.ReadFrame()
		if err != nil {
			return err
		}
		id := f.Header().StreamID
		switch f := f.(type) {
		case *http2.SettingsFrame:
			if f.IsAck() {
				break
			}
			_ = f.ForeachSetting(func(x http2.Setting) error {
				h.settings = append(h.settings, profile.Setting{ID: uint16(x.ID), Value: x.Val})
				if x.ID == http2.SettingInitialWindowSize {
					h.initial = int(x.Val)
				}
				return nil
			})
			_ = h.f.WriteSettingsAck()
		case *http2.WindowUpdateFrame:
			h.windowUpdate(id, f.Increment, paths[id])
			if err := h.send(); err != nil {
				return err
			}
		case *http2.HeadersFrame:
			fields, err := dec.DecodeFull(f.HeaderBlockFragment())
			if err != nil {
				return err
			}
			h.wins[id] = h.initial
			for _, x := range fields {
				if x.Name == ":path" {
					paths[id] = x.Value
				}
			}
			switch paths[id] {
			case "/stream":
				h.priority = f.Priority
				h.headers = h.request(fields)
			case "/":
				h.reply(id, "text/html", page)
			default:
				h.reply(id, "text/plain", "")
			}
		case *http2.DataFrame:
			h.chunk = max(h.chunk, len(f.Data()))
			if n := f.Header().Length; n > 0 {
				_ = h.f.WriteWindowUpdate(0, n)
				_ = h.f.WriteWindowUpdate(id, n)
			}
			if f.StreamEnded() {
				h.header(id, "application/octet-stream")
				h.big, h.left = id, download
				if err := h.send(); err != nil {
					return err
				}
			}
		case *http2.PingFrame:
			if !f.IsAck() {
				_ = h.f.WritePing(true, f.Data)
			}
		}
		if paths[id] == h.last && h.left == 0 && (h.last != "/stream" || h.big != 0) {
			_ = h.f.WriteGoAway(id, 0, nil)
			time.Sleep(50 * time.Millisecond)
			return h.Conn.Close()
		}
	}
}

func (h *http2Conn) windowUpdate(id, n uint32, path string) {
	least := func(p *uint32) {
		if *p == 0 || n < *p {
			*p = n
		}
	}
	switch {
	case id == 0:
		h.win += int(n)
		if h.window == 0 {
			h.window = n
		} else if h.big != 0 {
			least(&h.record.windowUpdate)
		}
	default:
		h.wins[id] += int(n)
		if path == "/stream" && h.big == 0 {
			h.stream = n
		} else if id == h.big {
			least(&h.streamUpdate)
		}
	}
}

func (h *http2Conn) header(id uint32, kind string) {
	var b bytes.Buffer
	e := hpack.NewEncoder(&b)
	_ = e.WriteField(hpack.HeaderField{Name: ":status", Value: "200"})
	_ = e.WriteField(hpack.HeaderField{Name: "content-type", Value: kind})
	_ = e.WriteField(hpack.HeaderField{Name: "cache-control", Value: "no-store"})
	_ = h.f.WriteHeaders(http2.HeadersFrameParam{StreamID: id, BlockFragment: b.Bytes(), EndHeaders: true})
}

func (h *http2Conn) reply(id uint32, kind, body string) {
	h.header(id, kind)
	_ = h.f.WriteData(id, true, []byte(body))
	h.win -= len(body)
}

func (h *http2Conn) send() error {
	const size = 1 << 14
	for h.left > 0 && h.win >= size && h.wins[h.big] >= size {
		h.left -= size
		h.win -= size
		h.wins[h.big] -= size
		if err := h.f.WriteData(h.big, h.left == 0, make([]byte, size)); err != nil {
			return err
		}
	}
	return nil
}

// the headers of a post request without what depends on this server
func (h *http2Conn) request(fields []hpack.HeaderField) (out [][2]string) {
	name := strings.TrimSuffix(strings.TrimPrefix(h.url, "https://"), "/")
	r := strings.NewReplacer(name, "{host}", "HeadlessChrome", "Chrome")
	for _, f := range fields {
		switch f.Name {
		case ":path":
			f.Value = "{path}"
		case "content-length":
			f.Value = "{length}"
		}
		out = append(out, [2]string{f.Name, r.Replace(f.Value)})
	}
	return out
}

// the ticket length that halves the range of the ech base
func (s *server) nextTicket() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.high-s.low > 32 || s.high-s.low < 2 {
		return 0
	}
	n := -(s.low+s.high)/2 - profile.PSKLength
	for n < 128 {
		n += 32
	}
	return n
}

func (s *server) measureECH(hello []byte) {
	h, err := parse(hello)
	if err != nil || h.ech == 0 {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	// base + rest is in (ech-32, ech]
	rest := profile.TicketLength
	if h.ticket > 0 {
		rest = profile.PSKLength + h.ticket
	}
	s.low, s.high = max(s.low, h.ech-32-rest), min(s.high, h.ech-rest)
}

func (s *server) profile() (*profile.Profile, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var hellos []*hello
	for _, r := range s.conns {
		h, err := parse(r.hello)
		if err != nil {
			return nil, err
		}
		hellos = append(hellos, h)
	}
	p, err := describe(hellos)
	if err != nil {
		return nil, err
	}
	if s.high-s.low == 1 {
		p.ECH.Lengths, p.ECH.Base = nil, uint16(s.high)
	} else if s.old != nil {
		// a rare one may be missing this time
		p.ECH.Lengths = union(p.ECH.Lengths, s.old.ECH.Lengths)
	}

	first := s.conns[0]
	for _, r := range s.conns[1:] {
		if !slices.Equal(r.settings, first.settings) || r.window != first.window || r.stream != first.stream ||
			r.priority != first.priority || !slices.Equal(r.headers, first.headers) {
			return nil, fmt.Errorf("connections differ: %+v and %+v", first, r)
		}
		first.chunk = max(first.chunk, r.chunk)
		first.windowUpdate = min(first.windowUpdate, r.windowUpdate)
		first.streamUpdate = min(first.streamUpdate, r.streamUpdate)
	}
	p.Settings, p.Window, p.StreamWindow = first.settings, first.window, first.stream
	p.WindowUpdate = threshold(first.windowUpdate, first.window+65535, first.windowUpdate)
	p.StreamUpdate = threshold(first.streamUpdate, p.Setting(4, 65535)+first.stream, p.WindowUpdate)
	p.Weight, p.Exclusive = first.priority.Weight, first.priority.Exclusive
	p.Headers, p.Chunk = first.headers, first.chunk
	return p, nil
}

// chrome updates a window when half of it is used. firefox has one number, but
// small updates of a stream come from the page reading slowly
func threshold(update, window, or uint32) uint32 {
	if half := window / 2; update >= half && update < half+1<<16 {
		return half
	}
	return or
}
