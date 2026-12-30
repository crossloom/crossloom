package h2

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/crossloom/crossloom/pkg/crossloom"
)

// split makes a stream of many requests, each complete in itself or with a body
// in one direction only. up requests carry one flag byte and data, the answers
// to down requests carry frames:
//
//	len:u16 data    0 is followed by a flag byte
//
// the session begins with the first request of either kind
type split struct {
	SessionTimeout crossloom.Duration `json:"session_timeout"`
	Up             upMessage          `json:"up"`
	Down           downMessage        `json:"down"`
}

type upMessage struct {
	Message
	Size     int                `json:"size"`
	Parallel int                `json:"parallel"`
	Pause    crossloom.Duration `json:"pause"`
	retry
}

type downMessage struct {
	Message
	// stream or poll
	Answer string             `json:"answer"`
	Size   int                `json:"size"`
	Time   crossloom.Duration `json:"time"`
	retry
}

type retry struct {
	Retries    int                `json:"retries"`
	RetryPause crossloom.Duration `json:"retry_pause"`
}

const (
	flagData   = iota
	flagEnd    // of this direction
	flagClosed // both

	maxFrame = 1<<16 - 1
	// waiting for the requests of a stream
	queued = 256 << 10
)

func parseSplit(raw json.RawMessage) (*split, error) {
	s := &split{}
	if err := crossloom.DecodeSettings(raw, s); err != nil {
		return nil, err
	}
	if s.SessionTimeout == 0 {
		return nil, errors.New("session_timeout is required")
	}
	if err := s.Up.check(); err != nil {
		return nil, fmt.Errorf("up: %w", err)
	}
	if err := s.Down.check(); err != nil {
		return nil, fmt.Errorf("down: %w", err)
	}
	if s.Up.Method == s.Down.Method && s.Up.Path == s.Down.Path {
		return nil, errors.New("up and down need another method or path")
	}
	return s, nil
}

func (m *upMessage) check() error {
	if err := m.compile(varSession, varSeq, varData); err != nil {
		return err
	}
	if m.uses(varSession) != 1 || m.uses(varSeq) != 1 || m.uses(varData) > 1 {
		return errors.New("{session} and {seq} have to be there once, {data} at most once")
	}
	if m.uses(varData) == 0 && bodiless(m.Method) {
		return fmt.Errorf("%s has no body, so it needs {data}", m.Method)
	}
	if m.Size < 1 || m.Parallel < 1 {
		return errors.New("size and parallel are required")
	}
	return m.retry.check()
}

func (m *downMessage) check() error {
	if err := m.compile(varSession, varOffset); err != nil {
		return err
	}
	if m.uses(varSession) != 1 || m.uses(varOffset) != 1 {
		return errors.New("{session} and {offset} have to be there once")
	}
	switch m.Answer {
	case "stream":
	case "poll":
		if m.Size < 1 || m.Time == 0 {
			return errors.New("poll needs size and time")
		}
	default:
		return errors.New("answer must be stream or poll")
	}
	if m.Size < 0 {
		return errors.New("size is negative")
	}
	return m.retry.check()
}

func (r *retry) check() error {
	if r.Retries < 0 {
		return errors.New("retries is negative")
	}
	return nil
}

func bodiless(method string) bool { return method == "GET" || method == "HEAD" }

// paths of the messages go below a path that ends with a slash
func (s *split) fits(base string) error {
	for _, m := range []*Message{&s.Up.Message, &s.Down.Message} {
		if p, _, _ := strings.Cut(m.Path, "?"); p != "" && !strings.HasSuffix(base, "/") {
			return fmt.Errorf("%s has to end with a / for the paths of requests", base)
		}
	}
	return nil
}
