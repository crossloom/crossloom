package main

import (
	"errors"
	"fmt"
	"io"
	"os"

	"github.com/crossloom/crossloom/config"
	"github.com/crossloom/crossloom/registry"
)

const usage = `usage: crossloom check <file>
       crossloom schema [<transport|inbound> <type>]
`

func main() {
	if err := run(os.Args[1:], os.Stdout, &registry.Default); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(args []string, out io.Writer, modules *registry.Modules) error {
	switch {
	case len(args) == 1 && (args[0] == "help" || args[0] == "--help" || args[0] == "-h"):
		_, err := io.WriteString(out, usage)
		return err
	case len(args) == 2 && args[0] == "check":
		file, err := os.Open(args[1])
		if err != nil {
			return err
		}
		defer file.Close()
		if err := config.Check(file, modules); err != nil {
			return fmt.Errorf("%s: %w", args[1], err)
		}
		return nil
	case len(args) == 1 && args[0] == "schema":
		_, err := out.Write(config.Schema())
		return err
	case len(args) == 3 && args[0] == "schema":
		schema, err := config.ModuleSchema(modules, args[1], args[2])
		if err != nil {
			return err
		}
		_, err = fmt.Fprintln(out, string(schema))
		return err
	default:
		return errors.New(usage[:len(usage)-1])
	}
}
