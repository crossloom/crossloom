//go:build unix

package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/crossloom/crossloom/core"
)

// reload applies the file again on every SIGHUP until ctx ends. Only what
// changed is touched; the api section is read once at start.
func reload(ctx context.Context, path string, c *core.Core) {
	hup := make(chan os.Signal, 1)
	signal.Notify(hup, syscall.SIGHUP)
	defer signal.Stop(hup)
	for {
		select {
		case <-ctx.Done():
			return
		case <-hup:
			f, err := load(path)
			if err == nil {
				err = c.Reconcile(f.State)
			}
			if err != nil {
				slog.Error("reload", "error", err)
				continue
			}
			slog.Info("reloaded", "file", path)
		}
	}
}
