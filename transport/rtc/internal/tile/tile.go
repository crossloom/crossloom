// package tile draws bytes as a picture of square cells, with reed-solomon
// parity over shards of it
package tile

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"

	"github.com/crossloom/crossloom/transport/rtc/internal/gf"
)

const (
	FrameW = 1080
	FrameH = 1080

	black  = 64
	white  = 192
	header = 20 // magic, id, count, length, crc32
	magic  = 0x544c4532
	sync   = 2 // rows at the top and at the bottom
	maxRS  = 200
	maxMod = 270
)

var errFrame = errors.New("tile: no payload in the frame")

type Codec struct {
	module, cols, rows, sync int
	data, parity, shard      int
	matrix                   [][]byte // by parity shard and data shard
	// for the correction: points of the code and its dual multipliers
	points, dual []byte
}

// a cell is module pixels wide, parity is in percent of the data
func New(module, percent int) (*Codec, error) {
	if module < 1 || module > maxMod || percent < 0 || percent > maxRS {
		return nil, fmt.Errorf("tile: module %d and parity %d%% are out of range", module, percent)
	}
	c := &Codec{module: module, cols: FrameW / module, rows: FrameH / module, data: 1}
	if c.rows > 2*sync {
		c.sync = sync
	}
	size := c.cols * (c.rows - 2*c.sync) / 8
	if percent > 0 {
		// 256 shards at most
		c.data = max(1, size/256)
		c.data = max(1, min(c.data, 256-(c.data*percent+99)/100))
		c.parity = (c.data*percent + 99) / 100
		c.data = min(c.data, 256-c.parity)
	}
	c.shard = size / (c.data + c.parity)
	if c.MaxPayload() <= 0 {
		return nil, fmt.Errorf("tile: module %d is too large", module)
	}
	c.prepare()
	return c, nil
}

// a column of the shards is a polynomial at the points 0, 1, 2...: the data is
// its first values, the parity is the next ones
func (c *Codec) prepare() {
	n := c.data + c.parity
	c.matrix = make([][]byte, c.parity)
	for p := range c.matrix {
		c.matrix[p] = make([]byte, c.data)
		for d := range c.matrix[p] {
			v := byte(1)
			for j := range c.data {
				if j != d {
					v = gf.Mul(v, gf.Div(byte(c.data+p)^byte(j), byte(d)^byte(j)))
				}
			}
			c.matrix[p][d] = v
		}
	}
	if c.parity < 2 || n > 255 {
		return
	}
	// moved by 255 no point is zero, which the solver can not have
	c.points, c.dual = make([]byte, n), make([]byte, n)
	for i := range n {
		v := byte(1)
		for j := range n {
			if j != i {
				v = gf.Mul(v, byte(i)^byte(j))
			}
		}
		c.points[i], c.dual[i] = byte(i)^255, gf.Div(1, v)
	}
}

func (c *Codec) MaxPayload() int { return c.data*c.shard - header }

func checksum(raw, payload []byte) uint32 {
	return crc32.Update(crc32.ChecksumIEEE(raw[:header-4]), crc32.IEEETable, payload)
}

func (c *Codec) Encode(payload []byte) ([]byte, error) {
	if len(payload) > c.MaxPayload() {
		return nil, fmt.Errorf("tile: payload %d is over %d", len(payload), c.MaxPayload())
	}
	wire := make([]byte, (c.data+c.parity)*c.shard)
	binary.BigEndian.PutUint32(wire, magic)
	binary.BigEndian.PutUint32(wire[8:], 1)
	binary.BigEndian.PutUint32(wire[12:], uint32(len(payload)))
	binary.BigEndian.PutUint32(wire[16:], checksum(wire, payload))
	copy(wire[header:], payload)
	c.addParity(wire[c.data*c.shard:], wire)
	return c.draw(wire), nil
}

func (c *Codec) addParity(to, wire []byte) {
	for p, row := range c.matrix {
		for d, v := range row {
			gf.MulAdd(to[p*c.shard:(p+1)*c.shard], wire[d*c.shard:(d+1)*c.shard], v)
		}
	}
}

func (c *Codec) Decode(frame []byte) ([]byte, error) {
	if len(frame) != FrameW*FrameH {
		return nil, fmt.Errorf("tile: %d bytes in the frame, not %d", len(frame), FrameW*FrameH)
	}
	wire := c.read(frame)
	if p := c.payload(wire); p != nil {
		return p, nil
	}
	c.correct(wire)
	if p := c.payload(wire); p != nil {
		return p, nil
	}
	return nil, errFrame
}

func (c *Codec) payload(wire []byte) []byte {
	n := binary.BigEndian.Uint32(wire[12:])
	if binary.BigEndian.Uint32(wire) != magic || n > uint32(c.MaxPayload()) {
		return nil
	}
	p := wire[header:][:n]
	if checksum(wire, p) != binary.BigEndian.Uint32(wire[16:]) {
		return nil
	}
	return p
}

// up to half of the parity in every column
func (c *Codec) correct(wire []byte) {
	if c.points == nil {
		return
	}
	diff := append([]byte(nil), wire[c.data*c.shard:]...)
	c.addParity(diff, wire)
	s := make([]byte, c.parity)
	for col := range c.shard {
		bad := byte(0)
		for p := range c.parity {
			bad |= diff[p*c.shard+col]
		}
		if bad == 0 {
			continue
		}
		clear(s)
		for i, x := range c.points {
			v := gf.Mul(c.dual[i], wire[i*c.shard+col])
			for j := range s {
				s[j] ^= v
				v = gf.Mul(v, x)
			}
		}
		x, y := gf.Solve(s)
		for i := range x {
			if at := int(x[i] ^ 255); at < len(c.points) {
				wire[at*c.shard+col] ^= gf.Div(y[i], c.dual[at])
			}
		}
	}
}

func (c *Codec) cell(frame []byte, col, row int) {
	for y := row * c.module; y < (row+1)*c.module; y++ {
		line := frame[y*FrameW+col*c.module:][:c.module]
		for x := range line {
			line[x] = black
		}
	}
}

func (c *Codec) draw(wire []byte) []byte {
	frame := make([]byte, FrameW*FrameH)
	for i := range frame {
		frame[i] = white
	}
	for row := range c.sync {
		for col := 0; col < c.cols; col += 2 {
			c.cell(frame, col, row)
			c.cell(frame, col, c.rows-1-row)
		}
	}
	for i := range len(wire) * 8 {
		if wire[i/8]>>(7-i%8)&1 != 0 {
			c.cell(frame, i%c.cols, c.sync+i/c.cols)
		}
	}
	return frame
}

func (c *Codec) read(frame []byte) []byte {
	wire := make([]byte, (c.data+c.parity)*c.shard)
	for i := range len(wire) * 8 {
		x := i%c.cols*c.module + c.module/2
		y := (c.sync+i/c.cols)*c.module + c.module/2
		if frame[y*FrameW+x] < (black+white)/2 {
			wire[i/8] |= 1 << (7 - i%8)
		}
	}
	return wire
}
