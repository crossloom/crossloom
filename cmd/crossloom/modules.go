package main

// in every binary; optional modules are in modules_*.go behind build tags
import (
	_ "github.com/crossloom/crossloom/inbound/crossloom"
	_ "github.com/crossloom/crossloom/inbound/http"
	_ "github.com/crossloom/crossloom/inbound/socks"
	_ "github.com/crossloom/crossloom/outbound/block"
	_ "github.com/crossloom/crossloom/outbound/crossloom"
	_ "github.com/crossloom/crossloom/outbound/direct"
	_ "github.com/crossloom/crossloom/transport/mock"
)
