//go:build mage

package main

import (
	"os"
	"os/exec"
	"strings"
)

var Default = Build

// bin/crossloom; $TAGS adds build tags, comma separated
func Build() error { return build(os.Getenv("TAGS")) }

// bin/crossloom with the tun inbound
func Tun() error { return build(strings.Trim(os.Getenv("TAGS")+",with_tun", ",")) }

func build(tags string) error {
	cmd := exec.Command("go", "build", "-trimpath", "-tags", tags, "-o", "bin/", "./cmd/crossloom")
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	return cmd.Run()
}
