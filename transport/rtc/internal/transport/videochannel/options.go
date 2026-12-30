package videochannel

import (
	"github.com/crossloom/crossloom/transport/rtc/internal/tile"
	"github.com/crossloom/crossloom/transport/rtc/internal/transport"
)

// package defaults for unset Options fields
const (
	defaultFPS        = 30
	defaultWidth      = 1920
	defaultHeight     = 1080
	defaultTileModule = 4
	defaultTileRS     = 20
	codecTile         = "tile"
)

type Options struct {
	Width      int
	Height     int
	FPS        int
	QRSize     int
	QRRecovery string
	Codec      string
	TileModule int
	TileRS     int
}

// marks Options as belonging to the transport options family
func (Options) TransportOptions() {}

// fills unset Options fields with the package defaults
func (o Options) withDefaults() Options {
	o.FPS = transport.NormalizeFPS(o.FPS, defaultFPS)
	if o.QRSize <= 0 {
		o.QRSize = defaultFragmentSize
	}
	if o.TileModule <= 0 {
		o.TileModule = defaultTileModule
	}
	// a zero RS budget is a valid choice (no Reed-Solomon parity); only an
	// unset/negative value falls back to the default
	if o.TileRS < 0 {
		o.TileRS = defaultTileRS
	}
	// the tile codec renders fixed-size frames, so its dimensions are not a
	// free choice
	if o.Codec == codecTile {
		if o.Width <= 0 {
			o.Width = tile.FrameW
		}
		if o.Height <= 0 {
			o.Height = tile.FrameH
		}
		return o
	}
	if o.Width <= 0 {
		o.Width = defaultWidth
	}
	if o.Height <= 0 {
		o.Height = defaultHeight
	}
	return o
}

func optionsFrom(cfg transport.Config) (Options, error) {
	opts, err := transport.OptionsAs[Options](cfg, "videochannel")
	if err != nil {
		return Options{}, err
	}
	return opts.withDefaults(), nil
}
