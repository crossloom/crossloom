// compares our ssh with the installed openssh: the first messages of both
// sides, and what the servers answer to a few hundred right and wrong clients
//
//	fingerprint [-run regexp] [-v] [ssh] [sshd]
//
// prints what differs and fails if anything does. it tries wrong passwords for
// the current user: do not run it as root, pam_faillock(8) may lock the account
package main

import (
	"bufio"
	"encoding/binary"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"github.com/crossloom/crypto/ssh"
)

func main() {
	run := flag.String("run", "", "only the probes that match")
	verbose := flag.Bool("v", false, "print what openssh answers")
	flag.Parse()
	client, server := "/usr/bin/ssh", "/usr/bin/sshd"
	if flag.NArg() > 0 {
		client = flag.Arg(0)
	}
	if flag.NArg() > 1 {
		server = flag.Arg(1)
	}
	only, err := regexp.Compile(*run)
	same := false
	if err == nil {
		same, err = compare(client, server, only, *verbose)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "fingerprint:", err)
		os.Exit(2)
	}
	if !same {
		os.Exit(1)
	}
	fmt.Println("same")
}

func compare(client, server string, only *regexp.Regexp, verbose bool) (bool, error) {
	dir, err := os.MkdirTemp("", "fingerprint")
	if err != nil {
		return false, err
	}
	defer os.RemoveAll(dir)
	var keys []string
	for _, kind := range []string{"rsa", "ecdsa", "ed25519"} {
		f := filepath.Join(dir, kind)
		if out, err := exec.Command("ssh-keygen", "-q", "-N", "", "-t", kind, "-f", f).CombinedOutput(); err != nil {
			return false, fmt.Errorf("ssh-keygen: %w: %s", err, out)
		}
		keys = append(keys, f)
	}

	real, err := fromClient(func(addr string) error {
		_, port, _ := net.SplitHostPort(addr)
		_ = exec.Command(client, "-F", "none", "-o", "BatchMode=yes", "-o", "UserKnownHostsFile=/dev/null", "-p", port, "127.0.0.1").Run()
		return nil
	})
	if err != nil {
		return false, fmt.Errorf("ssh: %w", err)
	}
	ours, err := fromClient(func(addr string) error {
		_, _ = ssh.Dial("tcp", addr, &ssh.ClientConfig{
			Config: ssh.Config{OpenSSH: true}, User: "x", HostKeyCallback: ssh.InsecureIgnoreHostKey()})
		return nil
	})
	if err != nil {
		return false, err
	}
	same := diff("client", real, ours)

	servers, who, stop, err := startServers(server, dir, keys)
	if err != nil {
		return false, err
	}
	defer stop()
	if real, err = hello(servers[0]); err != nil {
		return false, fmt.Errorf("sshd: %w", err)
	}
	if ours, err = hello(servers[1]); err != nil {
		return false, err
	}
	same = diff("server", real, ours) && same
	return compareProbes(servers, who, only, verbose) && same, nil
}

// the version line and the fields of the first packet
func fromClient(dial func(addr string) error) ([]string, error) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	defer l.Close()
	go func() { _ = dial(l.Addr().String()) }()
	_ = l.(*net.TCPListener).SetDeadline(time.Now().Add(10 * time.Second))
	c, err := l.Accept()
	if err != nil {
		return nil, err
	}
	return read(c)
}

func hello(addr string) ([]string, error) {
	c, err := net.Dial("tcp", addr)
	if err != nil {
		return nil, err
	}
	return read(c)
}

func read(c net.Conn) ([]string, error) {
	defer c.Close()
	_ = c.SetDeadline(time.Now().Add(10 * time.Second))
	if _, err := io.WriteString(c, "SSH-2.0-OpenSSH_10.0\r\n"); err != nil {
		return nil, err
	}
	r := bufio.NewReader(c)
	version, err := r.ReadString('\n')
	if err != nil {
		return nil, err
	}
	head := make([]byte, 5)
	if _, err := io.ReadFull(r, head); err != nil {
		return nil, err
	}
	b := make([]byte, binary.BigEndian.Uint32(head)-1)
	if _, err := io.ReadFull(r, b); err != nil {
		return nil, err
	}
	out := []string{"version " + strings.TrimSpace(version), fmt.Sprintf("padding %d", head[4])}
	if b[0] != 20 {
		return nil, errors.New("no kexinit")
	}
	names := []string{"kex", "host keys", "ciphers c2s", "ciphers s2c", "macs c2s", "macs s2c",
		"compression c2s", "compression s2c", "languages c2s", "languages s2c"}
	b = b[17:]
	for _, name := range names {
		n := binary.BigEndian.Uint32(b)
		out = append(out, name+" "+string(b[4:4+n]))
		b = b[4+n:]
	}
	return append(out, fmt.Sprintf("follows %d", b[0])), nil
}

func diff(what string, real, ours []string) bool {
	same := true
	for i := range real {
		if real[i] != ours[i] {
			fmt.Printf("%s\n  openssh: %s\n  ours:    %s\n", what, real[i], ours[i])
			same = false
		}
	}
	return same
}
