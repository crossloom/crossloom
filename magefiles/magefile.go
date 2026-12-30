//go:build mage

package main

import (
	"fmt"
	"os"
	"os/exec"
	"strings"
)

var Default = Build

const module = "github.com/crossloom/crossloom"

// modules with a go.mod of their own, each after those it needs
var nested = []string{"inbound/tun", "transport/ssh", "transport/h2", "transport/h2/utls", "transport/h2/spectre", "transport/rtc", "cmd/crossloom"}

// every optional module
const all = "with_tun,with_ssh,with_h2,with_utls,with_spectre,with_rtc"

// bin/crossloom; $TAGS adds build tags, comma separated
func Build() error { return build() }

// bin/crossloom with the tun inbound
func Tun() error { return build("with_tun") }

// bin/crossloom with the ssh transport
func Ssh() error { return build("with_ssh") }

// bin/crossloom with the h2 transport and its utls client
func H2() error { return build("with_h2,with_utls") }

// bin/crossloom with the rtc transport and loomrtc
func Rtc() error { return build("with_rtc") }

// bin/crossloom with every module
func Full() error { return build(all) }

func build(tags ...string) error {
	if t := os.Getenv("TAGS"); t != "" {
		tags = append(tags, t)
	}
	return run(".", nil, "go", "build", "-trimpath", "-tags", strings.Join(tags, ","), "-o", "bin/", "./cmd/crossloom")
}

// go vet in every module, for linux, macos and windows
func Vet() error {
	for _, goos := range []string{"linux", "darwin", "windows"} {
		fmt.Println(goos)
		env := []string{"GOOS=" + goos, "CGO_ENABLED=0"}
		for _, dir := range append([]string{"."}, nested...) {
			if err := run(dir, env, "go", "vet", "-tags", all, "./..."); err != nil {
				return err
			}
		}
	}
	return run("cmd/crossloom", nil, "go", "vet", "./...")
}

// makes the nested modules require $VERSION, like v0.2026.1229, of each other
// before it is published: commit, tag that with what is printed and push. until
// then go needs GOWORK=off here
func Pin() error {
	version := os.Getenv("VERSION")
	if version == "" {
		return fmt.Errorf("VERSION is required")
	}
	cache, err := exec.Command("go", "env", "GOMODCACHE").Output()
	if err != nil {
		return err
	}
	tmp, err := os.MkdirTemp("", "crossloom")
	if err != nil {
		return err
	}
	defer os.RemoveAll(tmp)
	// go takes our modules from a copy of the repository that has the tags
	repo := tmp + "/repo"
	if err := run(".", nil, "git", "clone", "-q", "--bare", ".", repo); err != nil {
		return err
	}
	env := []string{
		"GIT_CONFIG_COUNT=1", "GIT_CONFIG_KEY_0=url.file://" + repo + ".insteadOf", "GIT_CONFIG_VALUE_0=https://" + module,
		"GOWORK=off", "GOFLAGS=-mod=mod -modcacherw", "GOPRIVATE=" + module, "GOMODCACHE=" + tmp + "/mod",
		"GOPROXY=file://" + strings.TrimSpace(string(cache)) + "/cache/download,https://proxy.golang.org",
	}
	tag := func(name string) error {
		for _, args := range [][]string{{"read-tree", "HEAD"}, {"add", "-u"}, {"commit", "-q", "--allow-empty", "-m", name}, {"tag", name}} {
			if err := run(".", nil, "git", append([]string{"--git-dir", repo, "--work-tree", "."}, args...)...); err != nil {
				return err
			}
		}
		return nil
	}
	tags := []string{version}
	if err := tag(version); err != nil {
		return err
	}
	for i, dir := range nested {
		// sums of an earlier try
		if err := run(dir, nil, "sed", "-i", `\,^`+module+`[/ ],d`, "go.sum"); err != nil {
			return err
		}
		get := []string{"get", module + "@" + version}
		for _, m := range nested[:i] {
			if dir == "cmd/crossloom" || strings.HasPrefix(dir, m+"/") {
				get = append(get, module+"/"+m+"@"+version)
			}
		}
		if err := run(dir, env, "go", get...); err != nil {
			return err
		}
		if err := run(dir, env, "go", "mod", "tidy"); err != nil {
			return err
		}
		if err := tag(dir + "/" + version); err != nil {
			return err
		}
		tags = append(tags, dir+"/"+version)
	}
	if err := run("cmd/crossloom", env, "go", "build", "-tags", all, "-o", os.DevNull, "."); err != nil {
		return err
	}
	fmt.Println(strings.Join(tags, " "))
	return nil
}

func run(dir string, env []string, name string, args ...string) error {
	cmd := exec.Command(name, args...)
	cmd.Dir, cmd.Env = dir, append(os.Environ(), env...)
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	return cmd.Run()
}
