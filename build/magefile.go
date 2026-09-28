//go:build mage

package main

import (
	"os"
	"os/exec"
)

var Default = Build

// Build builds bin/crossloom. $TAGS lists extra build tags, comma
// separated, for example TAGS=with_tun.
func Build() error {
	cmd := exec.Command("go", "build", "-C", "..", "-trimpath", "-tags", os.Getenv("TAGS"), "-o", "bin/", "./cmd/crossloom")
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	return cmd.Run()
}
