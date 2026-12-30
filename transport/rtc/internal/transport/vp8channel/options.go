package vp8channel

import (
	"github.com/crossloom/crossloom/transport/rtc/internal/transport"
)

// defaultFPS bounds what one peer can be sent
const (
	defaultFPS       = 60
	defaultBatchSize = 64
)

type Options struct {
	FPS       int
	BatchSize int
}

// marks Options as belonging to the transport options family
func (Options) TransportOptions() {}

// fills unset Options fields with the package defaults
func (o Options) withDefaults() Options {
	o.FPS = transport.NormalizeFPS(o.FPS, defaultFPS)
	if o.BatchSize <= 0 {
		o.BatchSize = defaultBatchSize
	}
	return o
}

func optionsFrom(cfg transport.Config) (Options, error) {
	opts, err := transport.OptionsAs[Options](cfg, "vp8channel")
	if err != nil {
		return Options{}, err
	}
	return opts.withDefaults(), nil
}
