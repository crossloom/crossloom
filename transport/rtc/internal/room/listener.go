package room

import (
	"context"
	"errors"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/crossloom/crossloom/pkg/crossloom"

	"github.com/crossloom/crossloom/transport/rtc/internal/crypto"
	"github.com/crossloom/crossloom/transport/rtc/internal/engine"
	"github.com/crossloom/crossloom/transport/rtc/internal/logger"
	"github.com/crossloom/crossloom/transport/rtc/internal/server"
	"github.com/crossloom/crossloom/transport/rtc/internal/tunnelcore"
)

type ListenerSettings struct {
	Common
	Keys []string `json:"keys"`
	// one per line, # comments. read again when it changes
	KeysFile string `json:"keys_file"`
	// written on the first start
	IdentityFile string             `json:"identity_file"`
	RetryPause   crossloom.Duration `json:"retry_pause"`
}

// the server in its room. it joins again whenever that ends
type Listener struct {
	s      ListenerSettings
	cfg    server.Config
	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
}

func (s *ListenerSettings) New(udpTimeout time.Duration) (*Listener, error) {
	if (len(s.Keys) == 0) == (s.KeysFile == "") {
		return nil, errors.New("one of keys and keys_file is required")
	}
	if err := checkKeys(s.Keys); err != nil {
		return nil, err
	}
	if s.RetryPause == 0 {
		return nil, errors.New("retry_pause is required")
	}
	link, err := s.Common.link(true)
	if err != nil {
		return nil, err
	}
	liveness, err := s.liveness()
	if err != nil {
		return nil, err
	}
	l := &Listener{s: *s, cfg: server.Config{
		LinkConfig: link, Transport: s.Channel.Type, Keys: s.Keys, Liveness: liveness, UDPTimeout: udpTimeout,
	}}
	l.ctx, l.cancel = context.WithCancel(context.Background())
	return l, nil
}

func checkKeys(keys []string) error {
	for _, k := range keys {
		if !isKey(k) {
			return errors.New("a key is not 64 hex digits")
		}
	}
	return nil
}

func (l *Listener) Start(onStream func(string, *tunnelcore.Stream), onFlow func(string, *server.Flow)) error {
	l.cfg.OnStream, l.cfg.OnFlow = onStream, onFlow
	var err error
	if err = engine.CheckLocalIP(l.cfg.ICELocalIP, true); err != nil {
		return err
	}
	if l.s.KeysFile != "" {
		if l.cfg.Keys, err = readKeys(l.s.KeysFile); err != nil {
			return err
		}
	}
	if l.s.IdentityFile != "" {
		if l.cfg.Identity, err = crypto.LoadIdentityFile(l.s.IdentityFile); err != nil {
			return err
		}
		logger.Infof("server_key: %s", crypto.PublicHex(l.cfg.Identity))
	}
	l.wg.Go(l.run)
	return nil
}

func (l *Listener) run() {
	for {
		if l.s.KeysFile != "" {
			if keys, err := readKeys(l.s.KeysFile); err == nil {
				l.cfg.Keys = keys
			}
		}
		ctx, cancel := context.WithCancel(l.ctx)
		if t := time.Duration(l.s.SessionTime); t > 0 {
			ctx, cancel = context.WithTimeout(l.ctx, t)
		}
		var watch sync.WaitGroup
		if l.s.KeysFile != "" {
			reload := make(chan []string)
			l.cfg.Reload = reload
			watch.Go(func() { l.watchKeys(ctx, reload) })
		}
		err := server.Run(ctx, l.cfg)
		old := errors.Is(ctx.Err(), context.DeadlineExceeded)
		cancel()
		watch.Wait()
		if l.ctx.Err() != nil {
			return
		}
		if old {
			continue
		}
		if err == nil {
			err = errors.New("the room has ended")
		}
		logger.Errorf("joining again in %s: %v", time.Duration(l.s.RetryPause), err)
		select {
		case <-l.ctx.Done():
			return
		case <-time.After(time.Duration(l.s.RetryPause)):
		}
	}
}

func (l *Listener) Close() error {
	l.cancel()
	l.wg.Wait()
	return nil
}

func (l *Listener) watchKeys(ctx context.Context, reload chan<- []string) {
	last, _ := os.Stat(l.s.KeysFile)
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
		now, err := os.Stat(l.s.KeysFile)
		if err != nil || last != nil && now.ModTime().Equal(last.ModTime()) && now.Size() == last.Size() && os.SameFile(now, last) {
			continue
		}
		last = now
		keys, err := readKeys(l.s.KeysFile)
		if err != nil {
			logger.Errorf("the old keys stay: %v", err)
			continue
		}
		select {
		case reload <- keys:
		case <-ctx.Done():
			return
		}
	}
}

func readKeys(path string) ([]string, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var keys []string
	for line := range strings.Lines(string(data)) {
		line, _, _ = strings.Cut(line, "#")
		if line = strings.TrimSpace(line); line != "" {
			keys = append(keys, line)
		}
	}
	if len(keys) == 0 {
		return nil, errors.New(path + ": no keys")
	}
	if err := checkKeys(keys); err != nil {
		return nil, errors.New(path + ": " + err.Error())
	}
	return keys, nil
}
