//go:build with_rtc

package main

import (
	_ "github.com/crossloom/crossloom/transport/rtc"
	_ "github.com/crossloom/crossloom/transport/rtc/loomrtc"
)
