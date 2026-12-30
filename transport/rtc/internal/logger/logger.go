// package logger is slog with formats, and pion's logs through it
package logger

import (
	"context"
	"fmt"
	"log/slog"
	"strings"

	"github.com/pion/logging"
)

func put(l slog.Level, format string, v []any) {
	if on(l) {
		slog.Log(context.Background(), l, fmt.Sprintf(format, v...))
	}
}

func on(l slog.Level) bool { return slog.Default().Enabled(context.Background(), l) }

func IsVerbose() bool { return on(slog.LevelDebug) }

func Debugf(format string, v ...any)   { put(slog.LevelDebug, format, v) }
func Verbosef(format string, v ...any) { put(slog.LevelDebug, format, v) }
func Infof(format string, v ...any)    { put(slog.LevelInfo, format, v) }
func Warnf(format string, v ...any)    { put(slog.LevelWarn, format, v) }
func Errorf(format string, v ...any)   { put(slog.LevelError, format, v) }

type factory struct{ mask func(string) string }

func NewPionLoggerFactory() logging.LoggerFactory { return factory{} }

func NewMaskedPionLoggerFactory(mask func(string) string) logging.LoggerFactory {
	return factory{mask}
}

func (f factory) NewLogger(scope string) logging.LeveledLogger {
	return pion{scope: strings.ToLower(scope), mask: f.mask}
}

type pion struct {
	scope string
	mask  func(string) string
}

// some scopes only repeat what the rest says
func (p pion) put(l slog.Level, format string, v []any) {
	if !on(l) || p.scope == "srtp" || p.scope == "turnc" {
		return
	}
	s := format
	if v != nil {
		s = fmt.Sprintf(format, v...)
	}
	if low := strings.ToLower(s); strings.Contains(low, "refresh permissions") ||
		strings.Contains(low, "createpermission error response") {
		return
	}
	if p.mask != nil {
		s = p.mask(s)
	}
	slog.Log(context.Background(), l, "["+p.scope+"] "+s)
}

// trace is packet by packet
func (p pion) Trace(string)              {}
func (p pion) Tracef(string, ...any)     {}
func (p pion) Debug(s string)            { p.put(slog.LevelDebug, s, nil) }
func (p pion) Debugf(f string, v ...any) { p.put(slog.LevelDebug, f, v) }
func (p pion) Info(s string)             { p.put(slog.LevelDebug, s, nil) }
func (p pion) Infof(f string, v ...any)  { p.put(slog.LevelDebug, f, v) }
func (p pion) Warn(s string)             { p.put(slog.LevelWarn, s, nil) }
func (p pion) Warnf(f string, v ...any)  { p.put(slog.LevelWarn, f, v) }
func (p pion) Error(s string)            { p.put(slog.LevelError, s, nil) }
func (p pion) Errorf(f string, v ...any) { p.put(slog.LevelError, f, v) }
