// compares the first messages of our ssh with those of the installed openssh:
//
//	fingerprint [ssh] [sshd]
//
// prints what differs and fails if anything does
package main

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"github.com/crossloom/crypto/ssh"
)

func main() {
	client, server := "/usr/bin/ssh", "/usr/bin/sshd"
	if len(os.Args) > 1 {
		client = os.Args[1]
	}
	if len(os.Args) > 2 {
		server = os.Args[2]
	}
	same, err := compare(client, server)
	if err != nil {
		fmt.Fprintln(os.Stderr, "fingerprint:", err)
		os.Exit(2)
	}
	if !same {
		os.Exit(1)
	}
	fmt.Println("same")
}

func compare(client, server string) (bool, error) {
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

	config := "ListenAddress 127.0.0.1\nPort %s\nPidFile none\nStrictModes no\n"
	for _, k := range keys {
		config += "HostKey " + k + "\n"
	}
	if real, err = fromServer(func(addr string) (func(), error) {
		_, port, _ := net.SplitHostPort(addr)
		f := filepath.Join(dir, "sshd_config")
		if err := os.WriteFile(f, fmt.Appendf(nil, config, port), 0o600); err != nil {
			return nil, err
		}
		cmd := exec.Command(server, "-D", "-e", "-f", f)
		if err := cmd.Start(); err != nil {
			return nil, err
		}
		return func() { _ = cmd.Process.Kill(); _ = cmd.Wait() }, nil
	}); err != nil {
		return false, fmt.Errorf("sshd: %w", err)
	}
	if ours, err = fromServer(func(addr string) (func(), error) {
		c := &ssh.ServerConfig{Config: ssh.Config{OpenSSH: true}, NoClientAuth: true}
		for _, f := range keys {
			pem, err := os.ReadFile(f)
			if err != nil {
				return nil, err
			}
			k, err := ssh.ParsePrivateKey(pem)
			if err != nil {
				return nil, err
			}
			c.AddHostKey(k)
		}
		l, err := net.Listen("tcp", addr)
		if err != nil {
			return nil, err
		}
		go func() {
			for {
				nc, err := l.Accept()
				if err != nil {
					return
				}
				go func() { _, _, _, _ = ssh.NewServerConn(nc, c) }()
			}
		}()
		return func() { l.Close() }, nil
	}); err != nil {
		return false, err
	}
	return diff("server", real, ours) && same, nil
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

func fromServer(start func(addr string) (func(), error)) ([]string, error) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	addr := l.Addr().String()
	l.Close()
	stop, err := start(addr)
	if err != nil {
		return nil, err
	}
	defer stop()
	for range 50 {
		var c net.Conn
		if c, err = net.Dial("tcp", addr); err == nil {
			return read(c)
		}
		time.Sleep(100 * time.Millisecond)
	}
	return nil, err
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
