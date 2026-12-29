package main

import (
	"crypto/ed25519"
	"crypto/rand"
	"fmt"
	"strings"
	"time"
)

const (
	soon = 500 * time.Millisecond
	// longer than pam takes to refuse, at most 4.7 s
	pam = 5500 * time.Millisecond
)

// who may log in to both servers
type account struct {
	user string
	key  ed25519.PrivateKey
}

func (a *account) blob() string {
	return string(str("ssh-ed25519", string(a.key.Public().(ed25519.PublicKey))))
}

type probe struct {
	name string
	run  func(p *peer, a *account)
}

func probes() (all []probe) {
	add := func(name string, run func(p *peer, a *account)) { all = append(all, probe{name, run}) }

	for _, id := range []string{"", "\n", "\r\n", "GET / HTTP/1.1\r\nHost: x\r\n\r\n", "hello\n" + clientID + "\r\n",
		"\x16\x03\x01\x02\x00\x01\x00\x01\xfc\x03\x03" + strings.Repeat("\x55", 512),
		"\x03\x00\x00\x13\x0e\xe0\x00\x00\x00\x00\x00\x01\x00\x08\x00\x03\x00\x00\x00\n",
		"SSH-1.5-x\r\n", "SSH-1.99-x\r\n", "SSH-9.9-x\r\n", "SSH-2.0\r\n", "SSH-2.0-\r\n", "SSH-2.0-x", "SSH-2.0-x\n",
		"SSH-2.0-x y z\r\n", "SSH-2.0-x\r\r\n", "SSH-2.0-a\rb\r\n", "SSH-2.0-a\x00b\r\n", "SSH-\n", "SSH-2.0 x\n",
		"SSH- 2.0-x\r\n", "SSH-+2.7-x\r\n", "SSH-2-x\r\n", "ssh-2.0-x\r\n", " SSH-2.0-x\r\n", "SSH-2.0-\xff\xfe\r\n",
		"SSH-2.0-Probe-x\r\n", "SSH-2.0-My_SSH_Version_Mapper1\r\n", "SSH-2.0-Go\r\n", "SSH-2.0-libssh2_1.11\r\n",
		"SSH-2.0-" + strings.Repeat("a", 8184) + "\r\n", "SSH-2.0-" + strings.Repeat("a", 8185) + "\r\n",
		strings.Repeat("a", 9000)} {
		name := fmt.Sprintf("version %.40q", id)
		if len(id) > 40 {
			name += fmt.Sprintf(" %d", len(id))
		}
		add(name, func(p *peer, _ *account) { p.hello(id) })
	}
	add("nothing", func(p *peer, _ *account) { p.hello("") })

	// without a key exchange
	packets := map[string][]byte{"empty": nil, "ignore": cat(2, "x"), "bad ignore": cat(2, 1), "debug": cat(4, 0, "x", ""),
		"bad debug": cat(4, 0, "x"), "unimplemented": cat(3, uint32(0)), "bad unimplemented": cat(3, 1),
		"disconnect": cat(1, uint32(11), "bye", ""), "bad disconnect": cat(1, uint32(11)), "ping": cat(192, "x"),
		"bad ping": cat(192), "pong": cat(193, "x")}
	for _, i := range []int{0, 5, 6, 7, 19, 20, 21, 30, 31, 34, 49, 50, 51, 60, 61, 63, 79, 80, 90, 98, 127, 191, 194, 254, 255} {
		packets[fmt.Sprint("type ", i)] = cat(i)
	}
	length := func(n int) func(int) int { return func(int) int { return n } }
	wrongs := map[string]wrong{"length 0": {length: length(0)}, "length 4": {length: length(4)}, "length 5": {length: length(5)},
		"length 12": {length: length(12)}, "length 300000": {length: length(300000)}, "length 262148": {length: length(262148)},
		"length 262140": {length: length(262140)}, "length -1": {length: length(-1)}, "length +8": {length: func(n int) int { return n + 8 }},
		"padding 3": {padding: 3}, "padding 255": {padding: -1}, "corrupt": {flip: true},
		"5 bytes": {cut: 5}, "5 bytes of 300000": {length: length(300000), cut: 5}, "20 bytes": {cut: 20}}
	for name, b := range packets {
		add("before kexinit: "+name, func(p *peer, _ *account) {
			if p.start() {
				p.send(b)
			}
		})
		for mode, algo := range map[string]string{"strict": "", "": "curve25519-sha256", "ext-info": "curve25519-sha256,ext-info-c"} {
			add(fmt.Sprintf("after kexinit %s: %s", mode, name), func(p *peer, _ *account) {
				if p.start() {
					change := map[int]string{}
					if algo != "" {
						change[0] = algo
					}
					p.init(change)
					p.send(b)
					p.listen(soon / 2)
					if !p.closed {
						p.exchange()
					}
				}
			})
			add(fmt.Sprintf("after newkeys %s: %s", mode, name), func(p *peer, _ *account) {
				change := map[int]string{}
				if algo != "" {
					change[0] = algo
				}
				if p.keys(change) {
					p.send(b)
					p.listen(soon / 2)
					p.send(5, "ssh-userauth")
				}
			})
		}
		add("during the login: "+name, func(p *peer, a *account) {
			if p.login(nil) {
				p.auth(a.user, "none")
				p.send(b)
				p.listen(soon / 2)
				p.auth(a.user, "none")
			}
		})
	}
	for name, w := range wrongs {
		add("first packet: "+name, func(p *peer, _ *account) {
			if p.start() {
				p.sendWrong(w, cat(2, "xyz"))
			}
		})
		for _, c := range [][2]string{{"aes128-ctr", "hmac-sha2-256"}, {"aes128-ctr", "hmac-sha2-256-etm@openssh.com"},
			{"aes128-gcm@openssh.com", "hmac-sha2-256"}} {
			add(fmt.Sprintf("%s %s: %s", c[0], c[1], name), func(p *peer, _ *account) {
				if p.keys(map[int]string{2: c[0], 3: c[0], 4: c[1], 5: c[1]}) {
					p.sendWrong(w, cat(5, "ssh-userauth"))
				}
			})
		}
	}

	// key exchange
	for i, name := range []string{"key exchange", "host key", "cipher c2s", "cipher s2c", "mac c2s", "mac s2c", "compression c2s", "compression s2c"} {
		for _, algo := range []string{"foo", ""} {
			add(fmt.Sprintf("no common %s, %q", name, algo), func(p *peer, _ *account) {
				if p.start() {
					p.init(map[int]string{i: algo})
				}
			})
		}
	}
	add("languages", func(p *peer, _ *account) { p.keys(map[int]string{8: "ru", 9: "ru"}) })
	add("zlib", func(p *peer, a *account) {
		if p.login(map[int]string{6: "zlib@openssh.com", 7: "zlib@openssh.com"}) {
			p.auth(a.user, "none")
		}
	})
	add("zlib before the login", func(p *peer, _ *account) { p.keys(map[int]string{6: "zlib", 7: "zlib"}) })
	add("short kexinit", func(p *peer, _ *account) {
		if p.start() {
			p.send(kexInit(nil)[:60])
		}
	})
	add("long kexinit", func(p *peer, _ *account) {
		if p.start() {
			p.send(kexInit(nil), 0)
		}
	})
	for _, first := range []string{"curve25519-sha256", "ecdh-sha2-nistp256,curve25519-sha256", "mlkem768x25519-sha256,curve25519-sha256"} {
		add("guess "+first, func(p *peer, _ *account) {
			if p.start() {
				p.ourInit = kexInit(map[int]string{0: first})
				p.ourInit[len(p.ourInit)-5] = 1
				p.send(p.ourInit)
				p.send(30, strings.Repeat("x", 65))
				p.listen(soon / 2)
				if !p.closed {
					p.exchange()
				}
			}
		})
	}
	for _, strict := range []string{"", ",kex-strict-c-v00@openssh.com"} {
		add("ignore first"+strict, func(p *peer, _ *account) {
			if p.start() {
				p.send(2, "x")
				p.init(map[int]string{0: "curve25519-sha256" + strict})
				p.exchange()
			}
		})
	}
	for algo, sizes := range map[string][]int{"curve25519-sha256": {0, 31, 32, 33}, "ecdh-sha2-nistp256": {0, 32, 65},
		"ecdh-sha2-nistp521": {133}, "mlkem768x25519-sha256": {0, 32, 1184, 1216, 1217},
		"sntrup761x25519-sha512": {0, 32, 1158, 1189, 1190, 1191}} {
		for _, n := range sizes {
			for _, c := range []string{"\x00", "\xff", "\x04"} {
				add(fmt.Sprintf("%s: %d bytes %q", algo, n, c), func(p *peer, _ *account) {
					if p.start() {
						p.init(map[int]string{0: algo})
						p.send(30, strings.Repeat(c, n))
					}
				})
			}
		}
	}
	add("long kex init", func(p *peer, _ *account) {
		if p.start() {
			p.init(nil)
			p.send(30, strings.Repeat("a", 32), 0)
		}
	})
	add("packet before newkeys", func(p *peer, _ *account) {
		if p.start() {
			p.init(nil)
			p.send(30, strings.Repeat("a", 32))
			p.send(2, "x")
		}
	})

	// login
	for _, s := range []string{"ssh-connection", "", "foo", "ssh-userauth\x00", "ssh-user\x00auth", strings.Repeat("a", 3000)} {
		add(fmt.Sprintf("service %.20q", s), func(p *peer, _ *account) {
			if p.keys(nil) {
				p.send(5, s)
			}
		})
	}
	add("long service", func(p *peer, _ *account) {
		if p.keys(nil) {
			p.send(5, "ssh-userauth", 0)
		}
	})
	add("login without service", func(p *peer, a *account) {
		if p.keys(nil) {
			p.auth(a.user, "none")
		}
	})
	add("service twice", func(p *peer, a *account) {
		if p.login(nil) {
			p.auth(a.user, "none")
			p.send(5, "ssh-userauth")
			p.send(5, "ssh-connection")
		}
	})
	for name, b := range map[string][]byte{
		"in auth":      cat(7, uint32(1), "ext-info-in-auth@openssh.com", "0"),
		"in auth 1":    cat(7, uint32(1), "ext-info-in-auth@openssh.com", "1"),
		"in auth zero": cat(7, uint32(1), "ext-info-in-auth@openssh.com", "0\x000"),
		"none":         cat(7, uint32(0)), "unknown": cat(7, uint32(2), "a", "b", "c", "d"),
		"long": cat(7, uint32(1), "a", "b", 0), "short": cat(7, uint32(2), "a", "b"), "2000": cat(7, uint32(2000), "a", "b")} {
		add("extensions: "+name, func(p *peer, a *account) {
			if p.keys(nil) {
				p.send(b)
				p.send(b)
				p.send(5, "ssh-userauth")
				p.auth(a.user, "none")
				p.send(b)
			}
		})
	}
	for _, valid := range []bool{true, false} {
		who := func(a *account) string {
			if valid {
				return a.user
			}
			return "nobody-here"
		}
		login := func(name string, run func(p *peer, a *account, user string)) {
			add(fmt.Sprintf("login %v: %s", valid, name), func(p *peer, a *account) {
				if p.login(nil) {
					p.answer(pam)
					p.answer(pam)
					run(p, a, who(a))
				}
			})
		}
		login("nothing", func(*peer, *account, string) {})
		login("none 9 times", func(p *peer, _ *account, u string) {
			for range 9 {
				p.auth(u, "none")
			}
		})
		login("unknown method 9 times", func(p *peer, _ *account, u string) {
			for range 9 {
				p.auth(u, "foo")
			}
		})
		for _, m := range []string{"hostbased", "gssapi-with-mic", "", "PASSWORD", "publickey\x00"} {
			login(fmt.Sprintf("method %q", m), func(p *peer, _ *account, u string) { p.auth(u, m) })
		}
		login("another user", func(p *peer, _ *account, u string) { p.auth(u, "none"); p.auth("root", "none") })
		login("another service", func(p *peer, _ *account, u string) {
			p.auth(u, "none")
			p.send(50, u, "foo", "none")
		})
		login("wrong service", func(p *peer, a *account, u string) {
			p.send(50, u, "foo", "none")
			p.send(50, u, "foo", "publickey", 0, "ssh-ed25519", a.blob())
		})
		login("style", func(p *peer, a *account, u string) {
			p.auth(u+":x", "none")
			p.auth(u, "none")
			p.auth(u+":y", "publickey", 0, "ssh-ed25519", a.blob())
		})
		login("short request", func(p *peer, _ *account, u string) { p.send(50, u, "ssh-connection") })
		login("zero in the user", func(p *peer, _ *account, u string) { p.auth(u+"\x00x", "none") })
		login("long none", func(p *peer, _ *account, u string) { p.auth(u, "none", "x") })

		login("password", func(p *peer, _ *account, u string) { p.auth(u, "password", 0, "x"); p.answer(pam); p.auth(u, "none") })
		login("empty password", func(p *peer, _ *account, u string) { p.auth(u, "password", 0, ""); p.answer(pam) })
		login("password of 1025", func(p *peer, _ *account, u string) {
			p.auth(u, "password", 0, strings.Repeat("x", 1025))
			p.answer(pam)
		})
		login("password change", func(p *peer, _ *account, u string) { p.auth(u, "password", 1, "x", "y"); p.answer(pam) })
		login("short password change", func(p *peer, _ *account, u string) { p.auth(u, "password", 1, "x") })
		login("long password", func(p *peer, _ *account, u string) { p.auth(u, "password", 0, "x", "y") })
		login("zero in the password", func(p *peer, _ *account, u string) { p.auth(u, "password", 0, "x\x00y") })
		for _, d := range []string{"", "pam", "foo", "foo,pam", ",pam", "pam,", "foo,,pam", "pam\x00x"} {
			login(fmt.Sprintf("keyboard %q", d), func(p *peer, _ *account, u string) {
				p.auth(u, "keyboard-interactive", "", d)
			})
		}
		reply := func(name string, parts ...any) {
			login("reply "+name, func(p *peer, _ *account, u string) {
				p.auth(u, "keyboard-interactive", "", "")
				p.listen(soon / 2)
				p.send(append([]any{61}, parts...)...)
				p.answer(pam)
				p.send(append([]any{61}, parts...)...)
			})
		}
		reply("x", uint32(1), "x")
		reply("empty", uint32(1), "")
		reply("2000", uint32(1), strings.Repeat("x", 2000))
		reply("none", uint32(0))
		reply("two", uint32(2), "x", "y")
		reply("long", uint32(1), "x", "y")
		reply("short", uint32(1))
		reply("zero", uint32(1), "x\x00y")
		login("reply without a prompt", func(p *peer, _ *account, u string) { p.send(61, uint32(1), "x") })
		login("late reply", func(p *peer, _ *account, u string) {
			p.auth(u, "keyboard-interactive", "", "")
			p.auth(u, "none")
			p.send(61, uint32(1), "x")
		})

		_, other, _ := ed25519.GenerateKey(rand.Reader)
		stranger := &account{key: other}
		for name, k := range map[string]*account{"known": nil, "unknown": stranger} {
			key := func(name2 string, run func(p *peer, k *account, u string)) {
				login(name+" key, "+name2, func(p *peer, a *account, u string) {
					if k == nil {
						run(p, a, u)
					} else {
						run(p, k, u)
					}
				})
			}
			key("query", func(p *peer, k *account, u string) {
				for range 14 {
					p.auth(u, "publickey", 0, "ssh-ed25519", k.blob())
				}
			})
			key("queries and more", func(p *peer, k *account, u string) {
				for i := range 14 {
					p.auth(u, "publickey", 0, "ssh-ed25519", k.blob())
					if i%3 == 0 {
						p.auth(u, "none")
					}
				}
			})
			key("long query", func(p *peer, k *account, u string) { p.auth(u, "publickey", 0, "ssh-ed25519", k.blob(), 0) })
			key("wrong algorithm", func(p *peer, k *account, u string) { p.auth(u, "publickey", 0, "rsa-sha2-256", k.blob()) })
			key("no signature", func(p *peer, k *account, u string) { p.auth(u, "publickey", 1, "ssh-ed25519", k.blob()) })
			for sig, b := range map[string]string{"empty": "", "garbage": "abcdefgh", "wrong": string(str("ssh-ed25519", strings.Repeat("a", 64))),
				"short": string(str("ssh-ed25519", "aa")), "of rsa": string(str("rsa-sha2-256", strings.Repeat("a", 64)))} {
				key("signature "+sig, func(p *peer, k *account, u string) { p.auth(u, "publickey", 1, "ssh-ed25519", k.blob(), b) })
			}
			key("signature of another session", func(p *peer, k *account, u string) {
				data := cat("session", 50, u, "ssh-connection", "publickey", 1, "ssh-ed25519", k.blob())
				p.auth(u, "publickey", 1, "ssh-ed25519", k.blob(), string(str("ssh-ed25519", string(ed25519.Sign(k.key, data)))))
			})
			key("bound to a wrong host", func(p *peer, k *account, u string) {
				p.auth(u, "publickey-hostbound-v00@openssh.com", 0, "ssh-ed25519", k.blob(), "foo")
			})
			key("bound to nothing", func(p *peer, k *account, u string) {
				p.auth(u, "publickey-hostbound-v00@openssh.com", 0, "ssh-ed25519", k.blob())
			})
		}
		for name, parts := range map[string][]any{"no algorithm": {0}, "unknown algorithm": {0, "foo", "bar"}, "ssh-rsa": {0, "ssh-rsa", string(str("ssh-rsa", "a", "b"))},
			"broken": {0, "ssh-ed25519", "foo"}, "empty": {0, "ssh-ed25519", ""}, "short": {0, "ssh-ed25519", string(str("ssh-ed25519", "aa"))},
			"certificate": {0, "ssh-ed25519-cert-v01@openssh.com", "foo"}, "sk": {0, "sk-ssh-ed25519@openssh.com", string(str("sk-ssh-ed25519@openssh.com", strings.Repeat("a", 32), "ssh:"))},
			"mldsa": {0, "ssh-mldsa44-ed25519", "foo"}, "ecdsa": {0, "ecdsa-sha2-nistp256", string(str("ecdsa-sha2-nistp256", "nistp256", "foo"))}} {
			login("key "+name, func(p *peer, _ *account, u string) { p.auth(u, "publickey", parts...) })
		}
	}
	return all
}

func (p *peer) login(change map[int]string) bool {
	if !p.keys(change) {
		return false
	}
	p.send(5, "ssh-userauth")
	return true
}

func (p *peer) auth(user, method string, parts ...any) {
	p.send(append([]any{50, user, "ssh-connection", method}, parts...)...)
}
