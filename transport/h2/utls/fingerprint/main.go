// records what a browser sends over tls and http/2 and prints it as a profile:
//
//	fingerprint firefox /path/to/firefox > ../profile/firefox.json
//	fingerprint chrome /path/to/chrome > ../profile/chrome.json
//	fingerprint self firefox
//
// self does the same with our client, the output must be equal. browsers run
// headless with a new profile; certutil(1) of nss is needed for them
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"github.com/crossloom/crossloom/transport/h2"
	"github.com/crossloom/crossloom/transport/h2/utls"
	"github.com/crossloom/crossloom/transport/h2/utls/profile"
)

const host = "example.test"

func main() {
	if len(os.Args) != 3 {
		fmt.Fprintln(os.Stderr, "usage: fingerprint firefox|chrome BINARY\n       fingerprint self firefox|chrome")
		os.Exit(2)
	}
	if err := run(os.Args[1], os.Args[2]); err != nil {
		fmt.Fprintln(os.Stderr, "fingerprint:", err)
		os.Exit(1)
	}
}

func run(kind, arg string) error {
	dir, err := os.MkdirTemp("", "fingerprint")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	browser, last := kind, "/done"
	if kind == "self" {
		browser, last = arg, "/stream"
	}
	s, err := newServer(filepath.Join(dir, "ca.pem"), browser, last)
	if err != nil {
		return err
	}
	defer s.ln.Close()
	go s.serve()

	version := ""
	if kind == "self" {
		p, err := profile.Load(browser)
		if err != nil {
			return err
		}
		version = p.Version
		go self(ctx, s, browser, filepath.Join(dir, "ca.pem"))
	} else {
		out, err := exec.Command(arg, "--version").Output()
		if err != nil {
			return err
		}
		version = strings.TrimSpace(string(out))
		stop, err := start(ctx, browser, arg, dir, s.url)
		if err != nil {
			return err
		}
		defer stop()
	}
	select {
	case <-s.enough:
	case <-ctx.Done():
		return fmt.Errorf("only %d complete connections in a minute", s.seen())
	}
	p, err := s.profile()
	if err != nil {
		return err
	}
	p.Version = version
	e := json.NewEncoder(os.Stdout)
	e.SetIndent("", "  ")
	e.SetEscapeHTML(false)
	return e.Encode(p)
}

func start(ctx context.Context, browser, binary, dir, url string) (func(), error) {
	var cmd *exec.Cmd
	db := filepath.Join(dir, "profile")
	switch browser {
	case "firefox":
		if err := os.Mkdir(db, 0o700); err != nil {
			return nil, err
		}
		prefs := `user_pref("network.dns.localDomains", "` + host + `");
user_pref("network.captive-portal-service.enabled", false);
user_pref("network.connectivity-service.enabled", false);
user_pref("datareporting.policy.dataSubmissionEnabled", false);
user_pref("app.normandy.enabled", false);
`
		if err := os.WriteFile(filepath.Join(db, "user.js"), []byte(prefs), 0o600); err != nil {
			return nil, err
		}
		cmd = exec.CommandContext(ctx, binary, "--headless", "--no-remote", "--profile", db, url)
	case "chrome":
		cmd = exec.CommandContext(ctx, binary, "--headless=new", "--no-sandbox", "--no-first-run", "--disable-gpu",
			"--user-data-dir="+db, "--host-resolver-rules=MAP "+host+" 127.0.0.1", url)
		db = filepath.Join(dir, ".pki/nssdb")
		if err := os.MkdirAll(db, 0o700); err != nil {
			return nil, err
		}
	default:
		return nil, fmt.Errorf("unknown browser %q", browser)
	}
	for _, args := range [][]string{
		{"-N", "--empty-password"},
		{"-A", "-n", "ca", "-t", "C,,", "-i", filepath.Join(dir, "ca.pem")},
	} {
		if out, err := exec.Command("certutil", append([]string{"-d", "sql:" + db}, args...)...).CombinedOutput(); err != nil {
			return nil, fmt.Errorf("certutil: %w: %s", err, out)
		}
	}
	cmd.Env = append(os.Environ(), "HOME="+dir)
	cmd.WaitDelay = time.Second
	if err := cmd.Start(); err != nil {
		return nil, err
	}
	return func() {
		_ = cmd.Process.Signal(os.Interrupt)
		t := time.AfterFunc(3*time.Second, func() { _ = cmd.Process.Kill() })
		_ = cmd.Wait()
		t.Stop()
	}, nil
}

// one stream per connection, until the context ends
func self(ctx context.Context, s *server, browser, ca string) {
	u, err := url.Parse(s.url)
	if err != nil {
		panic(err)
	}
	settings := fmt.Sprintf(`{"browser": %q, "ca": %q, "connections": 1}`, browser, ca)
	d, err := utls.New(h2.Target{URL: u, Address: s.ln.Addr().String()}, json.RawMessage(settings))
	if err != nil {
		panic(err)
	}
	for ctx.Err() == nil {
		c, err := d.Request(ctx, &h2.Request{Method: "POST", Path: "/stream", Length: 40100})
		if err != nil {
			fmt.Fprintln(os.Stderr, "dial:", err)
			return
		}
		_, _ = c.Write(make([]byte, 100))
		time.Sleep(50 * time.Millisecond)
		_, _ = c.Write(make([]byte, 40000))
		_ = c.CloseWrite()
		if n, err := io.Copy(io.Discard, c); err != nil || n != download {
			fmt.Fprintln(os.Stderr, "read:", n, err)
		}
		c.Close()
		time.Sleep(50 * time.Millisecond)
	}
}
