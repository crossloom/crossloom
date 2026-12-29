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
var nested = []string{"inbound/tun", "transport/ssh", "transport/h2", "transport/h2/utls", "transport/h2/spectre", "cmd/crossloom"}

// every optional module
const all = "with_tun,with_ssh,with_h2,with_utls,with_spectre"

// bin/crossloom; $TAGS adds build tags, comma separated
func Build() error { return build() }

// bin/crossloom with the tun inbound
func Tun() error { return build("with_tun") }

// bin/crossloom with the ssh transport
func Ssh() error { return build("with_ssh") }

// bin/crossloom with the h2 transport and its utls client
func H2() error { return build("with_h2,with_utls") }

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

// makes the nested modules require the pushed commit $REV, so that they work
// outside of this repository too
func Pin() error {
	rev := os.Getenv("REV")
	if rev == "" {
		return fmt.Errorf("REV is required")
	}
	env := []string{"GOWORK=off", "GOPROXY=direct", "GOFLAGS=-mod=mod"}
	for i, dir := range nested {
		get := []string{"get", module + "@" + rev}
		for _, m := range nested[:i] {
			if dir == "cmd/crossloom" || strings.HasPrefix(dir, m+"/") {
				get = append(get, module+"/"+m+"@"+rev)
			}
		}
		if err := run(dir, env, "go", get...); err != nil {
			return err
		}
		if err := run(dir, env, "go", "mod", "tidy"); err != nil {
			return err
		}
	}
	return nil
}

func run(dir string, env []string, name string, args ...string) error {
	cmd := exec.Command(name, args...)
	cmd.Dir, cmd.Env = dir, append(os.Environ(), env...)
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	return cmd.Run()
}
