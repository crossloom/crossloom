// package qr writes and reads qr symbols in byte mode
package qr

import (
	"errors"
	"fmt"
	"math/bits"
	"sync"

	"github.com/crossloom/crossloom/transport/rtc/internal/gf"
)

type Level int

const (
	Low Level = iota
	Medium
	Quartile
	High
)

// the white border a reader needs, in modules
const Quiet = 4

var (
	ErrTooLong  = errors.New("qr: the payload is too long")
	ErrNotFound = errors.New("qr: no symbol in the frame")
	ErrDamaged  = errors.New("qr: the symbol is damaged")
)

// by level and version: blocks and check bytes in each
var blocks = [4][40]int{
	{1, 1, 1, 1, 1, 2, 2, 2, 2, 4, 4, 4, 4, 4, 6, 6, 6, 6, 7, 8, 8, 9, 9, 10, 12, 12, 12, 13, 14, 15, 16, 17, 18, 19, 19, 20, 21, 22, 24, 25},
	{1, 1, 1, 2, 2, 4, 4, 4, 5, 5, 5, 8, 9, 9, 10, 10, 11, 13, 14, 16, 17, 17, 18, 20, 21, 23, 25, 26, 28, 29, 31, 33, 35, 37, 38, 40, 43, 45, 47, 49},
	{1, 1, 2, 2, 4, 4, 6, 6, 8, 8, 8, 10, 12, 16, 12, 17, 16, 18, 21, 20, 23, 23, 25, 27, 29, 34, 34, 35, 38, 40, 43, 45, 48, 51, 53, 56, 59, 62, 65, 68},
	{1, 1, 2, 4, 4, 4, 5, 6, 8, 8, 11, 11, 16, 16, 18, 16, 19, 21, 25, 25, 25, 34, 30, 32, 35, 37, 40, 42, 45, 48, 51, 54, 57, 60, 63, 66, 70, 74, 77, 81},
}

var checks = [4][40]int{
	{7, 10, 15, 20, 26, 18, 20, 24, 30, 18, 20, 24, 26, 30, 22, 24, 28, 30, 28, 28, 28, 28, 30, 30, 26, 28, 30, 30, 30, 30, 30, 30, 30, 30, 30, 30, 30, 30, 30, 30},
	{10, 16, 26, 18, 24, 16, 18, 22, 22, 26, 30, 22, 22, 24, 24, 28, 28, 26, 26, 26, 26, 28, 28, 28, 28, 28, 28, 28, 28, 28, 28, 28, 28, 28, 28, 28, 28, 28, 28, 28},
	{13, 22, 18, 26, 18, 24, 18, 22, 20, 24, 28, 26, 24, 20, 30, 24, 28, 28, 26, 30, 28, 30, 30, 30, 30, 28, 30, 30, 30, 30, 30, 30, 30, 30, 30, 30, 30, 30, 30, 30},
	{17, 28, 22, 16, 22, 28, 26, 26, 24, 28, 24, 28, 22, 24, 24, 30, 28, 28, 26, 28, 30, 24, 30, 30, 30, 30, 30, 30, 30, 30, 30, 30, 30, 30, 30, 30, 30, 30, 30, 30},
}

// layout is what all symbols of a version share
type layout struct {
	size  int
	fixed []bool // black of the patterns, by y*size+x
	order []int  // modules of the data bits
}

var layouts [41]func() *layout

func init() {
	for v := 1; v <= 40; v++ {
		layouts[v] = sync.OnceValue(func() *layout { return newLayout(v) })
	}
}

func newLayout(v int) *layout {
	n := 17 + 4*v
	l := &layout{size: n, fixed: make([]bool, n*n)}
	taken := make([]bool, n*n)
	put := func(x, y int, black bool) { l.fixed[y*n+x], taken[y*n+x] = black, true }

	for i := range n {
		put(i, 6, i%2 == 0)
		put(6, i, i%2 == 0)
	}
	// with its white border
	finder := func(cx, cy int) {
		for y := max(0, cy-4); y <= min(n-1, cy+4); y++ {
			for x := max(0, cx-4); x <= min(n-1, cx+4); x++ {
				d := max(x-cx, cx-x, y-cy, cy-y)
				put(x, y, d != 4 && d != 2)
			}
		}
	}
	if v > 1 {
		count := v/7 + 2
		step := 26
		if v != 32 {
			step = (v*4 + count*2 + 1) / (count*2 - 2) * 2
		}
		at := make([]int, count)
		at[0] = 6
		for i := 1; i < count; i++ {
			at[i] = n - 7 - step*(count-1-i)
		}
		for i, y := range at {
			for j, x := range at {
				if i == 0 && (j == 0 || j == count-1) || j == 0 && i == count-1 {
					continue
				}
				for dy := -2; dy <= 2; dy++ {
					for dx := -2; dx <= 2; dx++ {
						put(x+dx, y+dy, max(dx, -dx, dy, -dy) != 1)
					}
				}
			}
		}
	}
	finder(3, 3)
	finder(n-4, 3)
	finder(3, n-4)
	for i := range 9 {
		if i != 6 {
			put(8, i, false)
			put(i, 8, false)
		}
	}
	for i := range 8 {
		put(n-1-i, 8, false)
		put(8, n-1-i, i == 7)
	}
	if v >= 7 {
		b := v<<12 | remainder(v<<12, 0x1f25)
		for i := range 18 {
			black := b>>i&1 != 0
			put(n-11+i%3, i/3, black)
			put(i/3, n-11+i%3, black)
		}
	}

	for right, up := n-1, true; right > 0; right, up = right-2, !up {
		if right == 6 {
			right--
		}
		for i := range n {
			y := i
			if up {
				y = n - 1 - i
			}
			for x := right; x > right-2; x-- {
				if !taken[y*n+x] {
					l.order = append(l.order, y*n+x)
				}
			}
		}
	}
	return l
}

func remainder(v, poly int) int {
	for n := bits.Len(uint(poly)); bits.Len(uint(v)) >= n; {
		v ^= poly << (bits.Len(uint(v)) - n)
	}
	return v
}

// where the 15 bits of the format are, twice
func (l *layout) format(i int) (a, b int) {
	n := l.size
	switch {
	case i < 6:
		a = i*n + 8
	case i < 8:
		a = (i+1)*n + 8
	case i == 8:
		a = 8*n + 7
	default:
		a = 8*n + 14 - i
	}
	if i < 8 {
		return a, 8*n + n - 1 - i
	}
	return a, (n-15+i)*n + 8
}

var levelBits = [4]int{1, 0, 3, 2}

func formatBits(level Level, mask int) int {
	v := (levelBits[level]<<3 | mask) << 10
	return (v | remainder(v, 0x537)) ^ 0x5412
}

func masked(mask, x, y int) bool {
	switch mask {
	case 0:
		return (x+y)%2 == 0
	case 1:
		return y%2 == 0
	case 2:
		return x%3 == 0
	case 3:
		return (x+y)%3 == 0
	case 4:
		return (x/3+y/2)%2 == 0
	case 5:
		return x*y%2+x*y%3 == 0
	case 6:
		return (x*y%2+x*y%3)%2 == 0
	default:
		return ((x+y)%2+x*y%3)%2 == 0
	}
}

// the split of a symbol's bytes: the last long blocks have a byte more of data
type split struct{ total, blocks, check, data, long int }

func splitOf(l *layout, v int, level Level) split {
	s := split{total: len(l.order) / 8, blocks: blocks[level][v-1], check: checks[level][v-1]}
	data := s.total - s.blocks*s.check
	s.data, s.long = data/s.blocks, data%s.blocks
	return s
}

func (s split) capacity() int { return s.data*s.blocks + s.long }

// each block's bytes and their places in the symbol
func (s split) each(f func(places []int)) {
	for b := range s.blocks {
		var p []int
		for i := range s.data {
			p = append(p, i*s.blocks+b)
		}
		if short := s.blocks - s.long; b >= short {
			p = append(p, s.data*s.blocks+b-short)
		}
		for i := range s.check {
			p = append(p, s.capacity()+i*s.blocks+b)
		}
		f(p)
	}
}

func countBits(v int) int {
	if v < 10 {
		return 8
	}
	return 16
}

// a square of Size modules without the quiet zone
type Symbol struct {
	Size  int
	black []bool
}

func (s *Symbol) Black(x, y int) bool { return s.black[y*s.Size+x] }

func Encode(payload []byte, level Level) (*Symbol, error) {
	for v := 1; v <= 40; v++ {
		l := layouts[v]()
		s := splitOf(l, v, level)
		if 4+countBits(v)+8*len(payload) > 8*s.capacity() {
			continue
		}
		return l.draw(s.fill(payload, countBits(v)), level), nil
	}
	return nil, fmt.Errorf("%w: %d bytes", ErrTooLong, len(payload))
}

// the bytes of the symbol
func (s split) fill(payload []byte, count int) []byte {
	const byteMode = 4
	data := make([]byte, 0, s.capacity()+4)
	acc, have := 0, 0
	add := func(v, n int) {
		acc, have = acc<<n|v, have+n
		for ; have >= 8; have -= 8 {
			data = append(data, byte(acc>>(have-8)))
		}
		acc &= 1<<have - 1
	}
	add(byteMode, 4)
	add(len(payload), count)
	for _, b := range payload {
		add(int(b), 8)
	}
	add(0, 4) // the terminator, and the bits are whole bytes again
	for pad := 0xec; len(data) < s.capacity(); pad ^= 0xec ^ 0x11 {
		data = append(data, byte(pad))
	}

	generator := make([]byte, s.check) // without the leading one
	generator[s.check-1] = 1
	for i := range s.check {
		for j := range generator {
			generator[j] = gf.Mul(generator[j], gf.Exp(i))
			if j+1 < len(generator) {
				generator[j] ^= generator[j+1]
			}
		}
	}
	out := make([]byte, s.total)
	s.each(func(places []int) {
		check := make([]byte, s.check+1)
		for _, at := range places[:len(places)-s.check] {
			out[at], data = data[0], data[1:]
			lead := check[0] ^ out[at]
			copy(check, check[1:])
			gf.MulAdd(check[:s.check], generator, lead)
		}
		for i, at := range places[len(places)-s.check:] {
			out[at] = check[i]
		}
	})
	return out
}

func (l *layout) draw(data []byte, level Level) *Symbol {
	const mask = 0
	s := &Symbol{Size: l.size, black: append([]bool(nil), l.fixed...)}
	for i, at := range l.order {
		bit := i/8 < len(data) && data[i/8]>>(7-i%8)&1 != 0
		s.black[at] = bit != masked(mask, at%l.size, at/l.size)
	}
	f := formatBits(level, mask)
	for i := range 15 {
		a, b := l.format(i)
		s.black[a] = f>>i&1 != 0
		s.black[b] = s.black[a]
	}
	return s
}

// reads the one upright symbol of a grayscale frame
func Decode(frame []byte, width, height int) ([]byte, error) {
	if len(frame) != width*height {
		return nil, fmt.Errorf("qr: %d bytes in the frame, not %d", len(frame), width*height)
	}
	s := find(frame, width, height)
	if s == nil {
		return nil, ErrNotFound
	}
	return s.read()
}

const dark = 128

// the box of rows and columns with the seven dark modules of a finder pattern
// in them, so a pixel that the video codec has made dark does not count
func find(frame []byte, w, h int) *Symbol {
	columns := make([]int, w)
	top, bottom := -1, -1
	for y := range h {
		n := 0
		for x, v := range frame[y*w : (y+1)*w] {
			if v < dark {
				n++
				columns[x]++
			}
		}
		if n >= 7 {
			if top < 0 {
				top = y
			}
			bottom = y
		}
	}
	left, right := -1, -1
	for x, n := range columns {
		if n >= 7 {
			if left < 0 {
				left = x
			}
			right = x
		}
	}
	if top < 0 || left < 0 {
		return nil
	}
	side, tall := right-left+1, bottom-top+1
	if d := side - tall; d > 2 || d < -2 {
		return nil
	}
	// the left edge of the finder is seven modules
	run := 0
	for y := top; y <= bottom && frame[y*w+left] < dark; y++ {
		run++
	}
	if run < 7 {
		return nil
	}
	v := (side*7/run - 17 + 2) / 4
	if v < 1 || v > 40 {
		return nil
	}
	n := 17 + 4*v
	s := &Symbol{Size: n, black: make([]bool, n*n)}
	for y := range n {
		line := frame[(top+(2*y+1)*tall/(2*n))*w:]
		for x := range n {
			s.black[y*n+x] = line[left+(2*x+1)*side/(2*n)] < dark
		}
	}
	return s
}

func (s *Symbol) read() ([]byte, error) {
	v := (s.Size - 17) / 4
	l := layouts[v]()
	level, mask, ok := s.format(l)
	if !ok {
		return nil, ErrDamaged
	}
	sp := splitOf(l, v, level)
	raw := make([]byte, sp.total)
	for i, at := range l.order[:sp.total*8] {
		if s.black[at] != masked(mask, at%s.Size, at/s.Size) {
			raw[i/8] |= 1 << (7 - i%8)
		}
	}
	data := make([]byte, 0, sp.capacity())
	sp.each(func(places []int) {
		block := make([]byte, len(places))
		for i, at := range places {
			block[i] = raw[at]
		}
		ok = correct(block, sp.check) && ok
		data = append(data, block[:len(block)-sp.check]...)
	})
	if !ok {
		return nil, ErrDamaged
	}

	count := countBits(v)
	head := int(data[0])<<16 | int(data[1])<<8 | int(data[2])
	length := head >> (20 - count) & (1<<count - 1)
	if head>>20 != 4 || 4+count+8*length > 8*len(data) {
		return nil, ErrDamaged
	}
	at := count / 8
	out := make([]byte, length)
	for i := range out {
		out[i] = data[at+i]<<4 | data[at+i+1]>>4
	}
	return out, nil
}

func (s *Symbol) format(l *layout) (Level, int, bool) {
	var a, b int
	for i := range 15 {
		x, y := l.format(i)
		if s.black[x] {
			a |= 1 << i
		}
		if s.black[y] {
			b |= 1 << i
		}
	}
	for level := Low; level <= High; level++ {
		for mask := range 8 {
			f := formatBits(level, mask)
			if min(bits.OnesCount(uint(f^a)), bits.OnesCount(uint(f^b))) <= 3 {
				return level, mask, true
			}
		}
	}
	return 0, 0, false
}

func correct(block []byte, check int) bool {
	s := make([]byte, check)
	bad := byte(0)
	for j := range s {
		for _, b := range block {
			s[j] = gf.Mul(s[j], gf.Exp(j)) ^ b
		}
		bad |= s[j]
	}
	if bad == 0 {
		return true
	}
	x, y := gf.Solve(s)
	for i := range x {
		at := len(block)
		for p := range block {
			if gf.Exp(len(block)-1-p) == x[i] {
				at = p
			}
		}
		if at == len(block) {
			return false
		}
		block[at] ^= y[i]
	}
	return len(x) > 0
}
