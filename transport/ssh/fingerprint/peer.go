package main

import (
	"bufio"
	"bytes"
	"crypto/aes"
	"crypto/cipher"
	"crypto/ecdh"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"syscall"
	"time"
)

// a client that can send anything. it writes down what the server does
type peer struct {
	c   net.Conn
	r   *bufio.Reader
	out direction
	in  direction
	// curve25519-sha256, aes128-ctr or aes128-gcm@openssh.com
	serverID        []byte
	ourInit, theirs []byte
	h, k, session   []byte
	strict          bool
	sentAt          time.Time
	log             []string
	closed          bool
}

type direction struct {
	seq    uint32
	stream cipher.Stream
	mac    []byte
	etm    bool
	aead   cipher.AEAD
	iv     []byte
}

const clientID = "SSH-2.0-OpenSSH_10.6"

func (p *peer) note(format string, args ...any) {
	s := fmt.Sprintf(format, args...)
	// pam waits for a second at least
	if time.Since(p.sentAt) > 700*time.Millisecond {
		s += ", late"
	}
	p.log = append(p.log, s)
}

func (p *peer) raw(b string) {
	p.sentAt = time.Now()
	_ = p.c.SetWriteDeadline(p.sentAt.Add(time.Second))
	_, _ = io.WriteString(p.c, b)
}

func str(parts ...string) (b []byte) {
	for _, s := range parts {
		b = binary.BigEndian.AppendUint32(b, uint32(len(s)))
		b = append(b, s...)
	}
	return b
}

func cat(parts ...any) (b []byte) {
	for _, x := range parts {
		switch x := x.(type) {
		case int:
			b = append(b, byte(x))
		case uint32:
			b = binary.BigEndian.AppendUint32(b, x)
		case string:
			b = append(b, str(x)...)
		case []byte:
			b = append(b, x...)
		}
	}
	return b
}

// how a packet is made wrong
type wrong struct {
	length  func(int) int
	padding int // -1 for 255
	flip    bool
	cut     int // bytes sent
}

func (p *peer) send(parts ...any) { p.sendWrong(wrong{}, cat(parts...)) }

func (p *peer) sendWrong(w wrong, payload []byte) {
	d := &p.out
	block, clear := 8, 0
	if d.stream != nil || d.aead != nil {
		block = 16
	}
	if d.etm || d.aead != nil {
		clear = 4
	}
	pad := block - (5-clear+len(payload))%block
	if pad < 4 {
		pad += block
	}
	b := binary.BigEndian.AppendUint32(nil, uint32(1+len(payload)+pad))
	if w.length != nil {
		binary.BigEndian.PutUint32(b, uint32(w.length(1+len(payload)+pad)))
	}
	b = append(b, byte(pad))
	switch {
	case w.padding > 0:
		b[4] = byte(w.padding)
	case w.padding < 0:
		b[4] = 255
	}
	b = append(append(b, payload...), make([]byte, pad)...)
	_, _ = rand.Read(b[len(b)-pad:])
	seq := binary.BigEndian.AppendUint32(nil, d.seq)
	switch {
	case d.aead != nil:
		b = append(b[:4:4], d.aead.Seal(nil, d.iv, b[4:], b[:4])...)
		next(d.iv)
	case d.stream != nil:
		plain := bytes.Clone(b)
		d.stream.XORKeyStream(b[clear:], b[clear:])
		m := hmac.New(sha256.New, d.mac)
		m.Write(seq)
		if d.etm {
			m.Write(b)
		} else {
			m.Write(plain)
		}
		b = m.Sum(b)
	}
	if w.flip {
		b[len(b)-1] ^= 1
	}
	if w.cut > 0 {
		b = b[:w.cut]
	}
	d.seq++
	p.raw(string(b))
}

func next(iv []byte) {
	binary.BigEndian.PutUint64(iv[4:], binary.BigEndian.Uint64(iv[4:])+1)
}

func (p *peer) read() ([]byte, error) {
	d := &p.in
	head := make([]byte, 4)
	if _, err := io.ReadFull(p.r, head); err != nil {
		return nil, err
	}
	sealed := bytes.Clone(head)
	if d.stream != nil && !d.etm {
		d.stream.XORKeyStream(head, head)
	}
	n := binary.BigEndian.Uint32(head)
	if n > 1<<18 {
		return nil, errors.New("not a packet")
	}
	tag := 0
	switch {
	case d.aead != nil:
		tag = 16
	case d.stream != nil:
		tag = 32
	}
	b := make([]byte, int(n)+tag)
	if _, err := io.ReadFull(p.r, b); err != nil {
		return nil, err
	}
	switch {
	case d.aead != nil:
		plain, err := d.aead.Open(nil, d.iv, b, sealed)
		if err != nil {
			return nil, err
		}
		next(d.iv)
		b = plain
	case d.stream != nil:
		b = b[:n]
		d.stream.XORKeyStream(b, b)
	}
	d.seq++
	return b[1 : len(b)-int(b[0])], nil
}

// reads until the server is quiet or gone
func (p *peer) listen(quiet time.Duration) {
	for !p.closed {
		_ = p.c.SetReadDeadline(time.Now().Add(quiet))
		b, err := p.read()
		if err != nil {
			p.end(err)
			return
		}
		p.packet(b)
	}
}

// one packet
func (p *peer) answer(wait time.Duration) {
	_ = p.c.SetReadDeadline(time.Now().Add(wait))
	if b, err := p.read(); err != nil {
		p.end(err)
	} else {
		p.packet(b)
	}
}

func (p *peer) end(err error) {
	var timeout net.Error
	switch {
	case errors.As(err, &timeout) && timeout.Timeout():
		return
	// a reset only means that something we sent was not read yet
	case errors.Is(err, io.EOF), errors.Is(err, syscall.ECONNRESET):
		p.note("closed")
	default:
		p.note("error %v", err)
	}
	p.closed = true
}

func (p *peer) packet(b []byte) {
	rest := b[1:]
	number := func() uint32 {
		if len(rest) < 4 {
			return 0
		}
		n := binary.BigEndian.Uint32(rest)
		rest = rest[4:]
		return n
	}
	text := func() string {
		n := min(int(number()), len(rest))
		s := string(rest[:n])
		rest = rest[n:]
		return s
	}
	switch b[0] {
	case 1:
		p.note("disconnect %d %q %q", number(), text(), text())
	case 3:
		p.note("unimplemented %d", number())
	case 4:
		p.note("debug") // names a file
	case 6:
		p.note("service %q", text())
	case 7:
		s := "extensions"
		for range number() {
			s += fmt.Sprintf(" %s=%q", text(), text())
		}
		p.note("%s", s)
	case 20:
		p.theirs = b
		p.note("kexinit")
	case 21:
		p.note("newkeys")
	case 31:
		p.note("kex reply")
	case 51:
		p.note("failure %q %d", text(), rest[0])
	case 60:
		p.note("prompt %q", rest)
	default:
		p.note("type %d, %d bytes", b[0], len(b))
	}
}

// the version of the server and its kexinit
func (p *peer) hello(id string) bool {
	_ = p.c.SetReadDeadline(time.Now().Add(10 * time.Second))
	line, err := p.r.ReadBytes('\n')
	if err != nil {
		p.end(err)
		return false
	}
	p.serverID = bytes.TrimRight(line, "\r\n")
	p.log = append(p.log, fmt.Sprintf("version %q", line))
	p.raw(id)
	return true
}

func (p *peer) start() bool {
	if !p.hello(clientID + "\r\n") {
		return false
	}
	b, err := p.read()
	if err != nil {
		p.end(err)
		return false
	}
	p.packet(b)
	return true
}

func kexInit(change map[int]string) []byte {
	lists := []string{"curve25519-sha256,ext-info-c,kex-strict-c-v00@openssh.com", "ssh-ed25519",
		"aes128-ctr", "aes128-ctr", "hmac-sha2-256", "hmac-sha2-256", "none", "none", "", ""}
	for i, s := range change {
		lists[i] = s
	}
	b := append([]byte{20}, make([]byte, 16)...)
	_, _ = rand.Read(b[1:])
	return append(append(b, str(lists...)...), 0, 0, 0, 0, 0)
}

func (p *peer) init(change map[int]string) {
	p.ourInit = kexInit(change)
	p.strict = bytes.Contains(p.ourInit, []byte("kex-strict-c-v00@openssh.com"))
	p.send(p.ourInit)
}

// a complete key exchange. false if the server did something else
func (p *peer) keys(change map[int]string) bool {
	if !p.start() {
		return false
	}
	p.init(change)
	return p.exchange()
}

func (p *peer) exchange() bool {
	_ = p.c.SetReadDeadline(time.Now().Add(10 * time.Second))
	ours, _ := ecdh.X25519().GenerateKey(rand.Reader)
	public := string(ours.PublicKey().Bytes())
	p.send(30, public)
	b, err := p.read()
	if err != nil || b[0] != 31 {
		if err != nil {
			p.end(err)
		} else {
			p.packet(b)
		}
		return false
	}
	p.packet(b)
	field := func() (s []byte) {
		n := binary.BigEndian.Uint32(b[1:])
		s = b[5 : 5+n]
		b = b[4+n:]
		return s
	}
	hostKey, theirs := field(), field()
	remote, err := ecdh.X25519().NewPublicKey(theirs)
	if err != nil {
		p.end(err)
		return false
	}
	secret, err := ours.ECDH(remote)
	if err != nil {
		p.end(err)
		return false
	}
	for secret[0] == 0 {
		secret = secret[1:]
	}
	if secret[0] >= 128 {
		secret = append([]byte{0}, secret...)
	}
	p.k = str(string(secret))
	h := sha256.Sum256(append(str(clientID, string(p.serverID), string(p.ourInit), string(p.theirs),
		string(hostKey), public, string(theirs)), p.k...))
	p.h = h[:]
	if p.session == nil {
		p.session = p.h
	}
	if b, err = p.read(); err != nil {
		p.end(err)
		return false
	}
	p.packet(b)
	p.newKeys(&p.in, 'B', 'D', 'F')
	p.send(21)
	p.newKeys(&p.out, 'A', 'C', 'E')
	return true
}

func (p *peer) newKeys(d *direction, iv, key, mac byte) {
	derive := func(tag byte, n int) []byte {
		s := sha256.Sum256(append(append(append(bytes.Clone(p.k), p.h...), tag), p.session...))
		return s[:n]
	}
	seq := d.seq
	if p.strict {
		seq = 0
	}
	c, _ := aes.NewCipher(derive(key, 16))
	*d = direction{seq: seq}
	if bytes.Contains(p.ourInit, []byte("aes128-gcm")) {
		d.aead, _ = cipher.NewGCM(c)
		d.iv = derive(iv, 12)
		return
	}
	d.stream = cipher.NewCTR(c, derive(iv, 16))
	d.mac = derive(mac, 32)
	d.etm = bytes.Contains(p.ourInit, []byte("etm@openssh.com"))
}
