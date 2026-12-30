// package names generates human-looking display names for SFU peers so a tunnel
// participant is indistinguishable from an ordinary attendee
package names

import (
	"crypto/rand"
	_ "embed"
	"math/big"
	"strings"
	"sync/atomic"
)

//go:embed data/names
var embeddedNames string

//go:embed data/surnames
var embeddedSurnames string

// swapped atomically so LoadNameFiles can run while other goroutines call
// Generate
var dictionaries atomic.Pointer[pool]

type pool struct {
	first []string
	last  []string
}

func init() {
	dictionaries.Store(&pool{
		first: parseLines(embeddedNames),
		last:  parseLines(embeddedSurnames),
	})
}

func parseLines(raw string) []string {
	lines := strings.Split(raw, "\n")
	out := make([]string, 0, len(lines))

	for _, line := range lines {
		if line = strings.TrimSpace(line); line != "" {
			out = append(out, line)
		}
	}

	return out
}

// returns a random display name assembled from the active dictionaries
func Generate() string {
	p := dictionaries.Load()
	if p == nil || len(p.first) == 0 || len(p.last) == 0 {
		return "anonymous user"
	}

	return p.first[randomIndex(len(p.first))] + " " + p.last[randomIndex(len(p.last))]
}

func randomIndex(limit int) int {
	if limit <= 1 {
		return 0
	}

	n, err := rand.Int(rand.Reader, big.NewInt(int64(limit)))
	if err != nil {
		return 0
	}

	return int(n.Int64())
}
