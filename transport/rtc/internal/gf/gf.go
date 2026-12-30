// package gf is GF(256) over x^8+x^4+x^3+x^2+1 and the error solver both
// reed-solomon codes of the videochannel use
package gf

var (
	exp [510]byte
	log [256]int
	// a row is the products of one number
	products [256][256]byte
)

func init() {
	x := 1
	for i := range 255 {
		exp[i], exp[i+255] = byte(x), byte(x)
		log[x] = i
		if x <<= 1; x > 255 {
			x ^= 0x11d
		}
	}
	for a := 1; a < 256; a++ {
		for b := 1; b < 256; b++ {
			products[a][b] = exp[log[a]+log[b]]
		}
	}
}

func Mul(a, b byte) byte { return products[a][b] }

func Div(a, b byte) byte {
	if a == 0 || b == 0 {
		return 0
	}
	return exp[log[a]+255-log[b]]
}

// the generator to the power of n, 0 <= n < 510
func Exp(n int) byte { return exp[n] }

func MulAdd(dst, src []byte, c byte) {
	if c == 0 {
		return
	}
	row := &products[c]
	dst = dst[:len(src)]
	for i, v := range src {
		dst[i] ^= row[v]
	}
}

func eval(poly []byte, x byte) byte {
	var y byte
	for i := len(poly) - 1; i >= 0; i-- {
		y = products[y][x] ^ poly[i]
	}
	return y
}

// finds the errors behind syndromes sj = sum of y*x^j
func Solve(s []byte) (x, y []byte) {
	// berlekamp and massey
	locator, prev := []byte{1}, []byte{1}
	n, m, last := 0, 1, byte(1)
	for i := range s {
		d := s[i]
		for j := 1; j <= n && j < len(locator); j++ {
			d ^= products[locator[j]][s[i-j]]
		}
		if d == 0 {
			m++
			continue
		}
		next := make([]byte, max(len(locator), len(prev)+m))
		copy(next, locator)
		MulAdd(next[m:], prev, Div(d, last))
		if 2*n <= i {
			prev, last, m, n = locator, d, 1, i+1-n
		} else {
			m++
		}
		locator = next
	}
	for len(locator) > 1 && locator[len(locator)-1] == 0 {
		locator = locator[:len(locator)-1]
	}
	if n == 0 || 2*n > len(s) || len(locator)-1 != n {
		return nil, nil
	}
	// forney: y = x * omega(1/x) / locator'(1/x)
	omega := make([]byte, n)
	for i := range omega {
		for j := 0; j <= i; j++ {
			omega[i] ^= products[locator[j]][s[i-j]]
		}
	}
	slope := make([]byte, n)
	for i := 1; i <= n; i += 2 {
		slope[i-1] = locator[i]
	}
	for v := 1; v < 256; v++ {
		inv := Div(1, byte(v))
		if eval(locator, inv) != 0 {
			continue
		}
		x = append(x, byte(v))
		y = append(y, products[v][Div(eval(omega, inv), eval(slope, inv))])
	}
	if len(x) != n {
		return nil, nil
	}
	return x, y
}
