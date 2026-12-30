package bitrix24

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"
)

const (
	// the quiet a page read is given up after, pageTries how often it is asked
	// and pageLimit what all of them may take
	pageStall = 4 * time.Second
	pageTries = 6
	pageLimit = 30 * time.Second
)

var errStalled = errors.New("no bytes arrived")

// loads a conference page and returns its status and body
func LoadPage(
	ctx context.Context, client *http.Client, stall time.Duration,
	request func(ctx context.Context) (*http.Request, error),
) (int, []byte, error) {
	if stall == 0 {
		stall = pageStall
	}
	ctx, cancel := context.WithTimeout(ctx, pageLimit)
	defer cancel()
	var (
		got   reply
		again bool
		err   error
	)
	for range pageTries {
		got, again, err = askPage(ctx, client, stall, request)
		if !again || ctx.Err() != nil {
			break
		}
	}
	return got.status, got.body, err
}

func askPage(
	ctx context.Context, client *http.Client, stall time.Duration,
	request func(ctx context.Context) (*http.Request, error),
) (reply, bool, error) {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	timer := time.AfterFunc(stall, func() { cancel(errStalled) })
	defer timer.Stop()
	req, err := request(ctx)
	if err != nil {
		return reply{}, false, err
	}
	// the connection is not used again: over HTTP/2 giving a request up would
	// otherwise leave the next one on the same silent connection
	req.Close = true
	unbounded := *client
	unbounded.Timeout = 0 // the quiet rule and pageLimit bound it
	read := &kicking{kick: func() { timer.Reset(stall) }}
	got, err := sendThrough(&unbounded, req, stepPage, func(body io.Reader) io.Reader {
		timer.Reset(stall)
		read.r = body
		return read
	})
	// without an error too: a server may answer the goodbye of a try that was
	// given up by ending the body
	if errors.Is(context.Cause(ctx), errStalled) {
		return reply{}, true, fmt.Errorf("%w: %s: %w", ErrUnreachable, stepPage, errStalled)
	}
	return got, read.broke, err
}

// says so at every read that brought something, and keeps whether the body
// broke off before its end
type kicking struct {
	r     io.Reader
	kick  func()
	broke bool
}

func (k *kicking) Read(p []byte) (int, error) {
	n, err := k.r.Read(p)
	if n > 0 {
		k.kick()
	}
	k.broke = err != nil && !errors.Is(err, io.EOF)
	return n, err
}
