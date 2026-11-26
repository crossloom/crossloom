package main

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/crossloom/crossloom/api"
	"github.com/crossloom/crossloom/config"
	"github.com/crossloom/crossloom/core"
	"github.com/crossloom/crossloom/pkg/crossloom"
)

const usage = `usage: crossloom run <file>
       crossloom check <file>
       crossloom keygen
       crossloom modules
`

func main() {
	if err := run(os.Args[1:], os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, "crossloom:", err)
		os.Exit(1)
	}
}

func run(args []string, out io.Writer) error {
	switch {
	case len(args) == 2 && args[0] == "run":
		return serve(args[1])
	case len(args) == 2 && args[0] == "check":
		f, err := load(args[1])
		if err != nil {
			return err
		}
		return core.Check(f.State)
	case len(args) == 1 && args[0] == "keygen":
		var b [32]byte
		rand.Read(b[:])
		_, err := fmt.Fprintln(out, base64.RawURLEncoding.EncodeToString(b[:]))
		return err
	case len(args) == 1 && args[0] == "modules":
		in, outb, tr := crossloom.Modules()
		_, err := fmt.Fprintf(out, "inbounds: %s\noutbounds: %s\ntransports: %s\n",
			strings.Join(in, " "), strings.Join(outb, " "), strings.Join(tr, " "))
		return err
	case len(args) == 1 && (args[0] == "help" || args[0] == "-h" || args[0] == "--help"):
		_, err := io.WriteString(out, usage)
		return err
	}
	return errors.New(strings.TrimSuffix(usage, "\n"))
}

func load(path string) (config.File, error) {
	file, err := os.Open(path)
	if err != nil {
		return config.File{}, err
	}
	defer file.Close()
	f, err := config.Read(file)
	if err != nil {
		return config.File{}, fmt.Errorf("%s: %w", path, err)
	}
	return f, nil
}

func serve(path string) error {
	f, err := load(path)
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	c := core.New()
	if err := c.Apply(f.State); err != nil {
		return errors.Join(err, c.Close())
	}
	if f.API != nil {
		srv, err := api.Start(*f.API, c)
		if err != nil {
			return errors.Join(err, c.Close())
		}
		defer srv.Close()
		slog.Info("api listening", "address", srv.Addr().String())
	}
	slog.Info("running", "inbounds", len(f.Inbounds), "outbounds", len(f.Outbounds), "routes", len(f.Routes))
	reload(ctx, path, c)
	slog.Info("stopping")
	return c.Close()
}
