package videochannel

import (
	"errors"
	"fmt"

	"github.com/crossloom/crossloom/transport/rtc/internal/qr"
	"github.com/crossloom/crossloom/transport/rtc/internal/tile"
)

var (
	ErrUnexpectedQRFrameSize = errors.New("unexpected qr frame size")
	ErrQRTooLarge            = errors.New("qr symbol larger than the frame")
)

// the side, in pixels, of the grid every QR module edge is drawn on: VP8's
// transform block
const qrBlock = 4

type visualCodec struct {
	tile          *tile.Codec // nil is qr
	level         qr.Level
	idle          []byte
	width, height int
}

func newVisualCodec(width, height int, codec, recovery string, tileModule, tileRS int) (*visualCodec, error) {
	c := &visualCodec{width: width, height: height, level: eccLevel(recovery)}
	c.idle = whiteFrame(width, height)
	if codec == codecTile {
		var err error
		if c.tile, err = tile.New(tileModule, tileRS); err != nil {
			return nil, err
		}
	}
	return c, nil
}

func (c *visualCodec) render(payload []byte) ([]byte, error) {
	switch {
	case len(payload) == 0:
		return c.idle, nil
	case c.tile != nil:
		return c.tile.Encode(payload)
	}
	return renderQR(payload, c.level, c.width, c.height)
}

// nil without an error is a frame with nothing in it
func (c *visualCodec) extract(frame []byte) ([]byte, error) {
	if c.tile != nil {
		p, err := c.tile.Decode(frame)
		if err != nil {
			return nil, nil
		}
		return p, nil
	}
	if len(frame) != c.width*c.height {
		return nil, fmt.Errorf("%w: got %d expected %dx%d=%d",
			ErrUnexpectedQRFrameSize, len(frame), c.width, c.height, c.width*c.height)
	}
	p, err := qr.Decode(frame, c.width, c.height)
	if errors.Is(err, qr.ErrNotFound) {
		return nil, nil
	}
	return p, err
}

func eccLevel(level string) qr.Level {
	switch level {
	case "medium":
		return qr.Medium
	case "high":
		return qr.Quartile
	case "highest":
		return qr.High
	default:
		return qr.Low
	}
}

func whiteFrame(width, height int) []byte {
	frame := make([]byte, width*height)
	for i := range frame {
		frame[i] = 0xff
	}
	return frame
}

// the symbol and its quiet zone in the middle of a white frame
func renderQR(payload []byte, level qr.Level, width, height int) ([]byte, error) {
	s, err := qr.Encode(payload, level)
	if err != nil {
		return nil, err
	}
	modules := s.Size + 2*qr.Quiet
	scale, left, top := qrPlacement(modules, width, height)
	if scale == 0 {
		return nil, fmt.Errorf("%w: %d modules in %dx%d", ErrQRTooLarge, modules, width, height)
	}
	frame := whiteFrame(width, height)
	for row := range s.Size {
		for col := range s.Size {
			if !s.Black(col, row) {
				continue
			}
			x := left + (col+qr.Quiet)*scale
			for y := top + (row+qr.Quiet)*scale; y < top+(row+qr.Quiet+1)*scale; y++ {
				clear(frame[y*width+x : y*width+x+scale])
			}
		}
	}
	return frame, nil
}

// where a symbol modules wide goes in a width x height frame
func qrPlacement(modules, width, height int) (int, int, int) {
	if modules <= 0 {
		return 0, 0, 0
	}
	scale := min(qrBlock, min(width, height)/modules)
	if scale == 0 {
		return 0, 0, 0
	}
	side := modules * scale
	left := (width - side) / 2
	top := (height - side) / 2
	return scale, left - left%qrBlock, top - top%qrBlock
}
