//go:build mage

package main

import "github.com/magefile/mage/sh"

var Default = Build

// Build compiles Crossloom into bin/.
func Build() error {
	return sh.RunV("go", "build", "-C", "..", "-trimpath", "-o", "bin/", "./cmd/crossloom")
}
