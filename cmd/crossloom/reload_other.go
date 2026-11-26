//go:build !unix

package main

import (
	"context"

	"github.com/crossloom/crossloom/core"
)

func reload(ctx context.Context, _ string, _ *core.Core) { <-ctx.Done() }
