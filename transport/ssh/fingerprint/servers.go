package main

import (
	"bufio"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"os/exec"
	"os/user"
	"path/filepath"
	"regexp"
	"slices"
	"sync"
	"time"

	"github.com/crossloom/crossloom/pkg/crossloom"
	_ "github.com/crossloom/crossloom/transport/ssh"
)

func freeAddr() (string, error) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return "", err
	}
	defer l.Close()
	return l.Addr().String(), nil
}

// sshd and ours, with the same keys and the same account
func startServers(sshd, dir string, hostKeys []string) (addrs [2]string, who *account, stop func(), err error) {
	for i := range addrs {
		if addrs[i], err = freeAddr(); err != nil {
			return
		}
	}
	u, err := user.Current()
	if err != nil {
		return
	}
	who = &account{user: u.Username}
	public, key, err := ed25519.GenerateKey(nil)
	if err != nil {
		return
	}
	who.key = key
	authorized := filepath.Join(dir, "authorized_keys")
	line := "ssh-ed25519 " + base64.StdEncoding.EncodeToString(str("ssh-ed25519", string(public))) + "\n"
	if err = os.WriteFile(authorized, []byte(line), 0o600); err != nil {
		return
	}

	_, port, _ := net.SplitHostPort(addrs[0])
	config := "ListenAddress 127.0.0.1\nPort " + port + "\nAuthorizedKeysFile " + authorized +
		"\nPidFile none\nStrictModes no\nUsePAM yes\nPerSourcePenalties no\nMaxStartups 1000\n"
	for _, k := range hostKeys {
		config += "HostKey " + k + "\n"
	}
	file := filepath.Join(dir, "sshd_config")
	if err = os.WriteFile(file, []byte(config), 0o600); err != nil {
		return
	}
	cmd := exec.Command(sshd, "-D", "-e", "-f", file)
	if os.Getuid() != 0 {
		// it needs to be root somewhere to give its rights away
		cmd = exec.Command("unshare", "-U", "--map-user="+u.Uid, "--map-group="+u.Gid, sshd, "-D", "-e", "-f", file)
	}
	if log := os.Getenv("SSHD_LOG"); log != "" {
		if cmd.Stderr, err = os.Create(log); err != nil {
			return
		}
	}
	if err = cmd.Start(); err != nil {
		return
	}

	settings, _ := json.Marshal(map[string]any{"server": map[string]any{"type": "builtin", "settings": map[string]any{
		"listen": addrs[1], "host_keys": hostKeys, "user": u.Username, "authorized_keys": authorized,
		"target": "127.0.0.1:1", "window": 1 << 21}}})
	l, err := crossloom.NewListener(crossloom.Spec{Type: "ssh", Settings: settings})
	if err == nil {
		err = l.Listen()
	}
	stop = func() {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		if l != nil {
			_ = l.Close()
		}
	}
	for range 50 {
		var c net.Conn
		if c, err = net.Dial("tcp", addrs[0]); err == nil {
			c.Close()
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	stop()
	return
}

func compareProbes(addrs [2]string, who *account, only *regexp.Regexp, verbose bool) bool {
	var mu sync.Mutex
	var wg sync.WaitGroup
	same, n := true, 0
	slots := make(chan struct{}, 24)
	for _, pr := range probes() {
		if !only.MatchString(pr.name) {
			continue
		}
		n++
		wg.Go(func() {
			slots <- struct{}{}
			defer func() { <-slots }()
			var logs [2][]string
			var both sync.WaitGroup
			for i, addr := range addrs {
				both.Go(func() { logs[i] = pr.try(addr, who) })
			}
			both.Wait()
			mu.Lock()
			defer mu.Unlock()
			if verbose {
				fmt.Printf("%s\n  %q\n", pr.name, logs[0])
			}
			if !slices.Equal(logs[0], logs[1]) {
				fmt.Printf("%s\n  openssh: %q\n  ours:    %q\n", pr.name, logs[0], logs[1])
				same = false
			}
		})
	}
	wg.Wait()
	fmt.Println(n, "probes")
	return same
}

func (pr *probe) try(addr string, who *account) []string {
	c, err := net.Dial("tcp", addr)
	if err != nil {
		return []string{err.Error()}
	}
	defer c.Close()
	p := &peer{c: c, r: bufio.NewReader(c), sentAt: time.Now()}
	pr.run(p, who)
	p.listen(soon)
	return p.log
}
