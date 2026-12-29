package shape

import (
	"fmt"
	"math/rand/v2"
	"strings"
	"time"
)

// DurationRange is like Range: "0s-200ms"
type DurationRange struct{ Min, Max time.Duration }

func (r DurationRange) pick() time.Duration { return r.Min + rand.N(r.Max-r.Min+1) }

func (r DurationRange) MarshalText() ([]byte, error) {
	return []byte(r.Min.String() + "-" + r.Max.String()), nil
}

func (r *DurationRange) UnmarshalText(b []byte) error {
	low, high, ok := strings.Cut(string(b), "-")
	if !ok {
		high = low
	}
	var err, err2 error
	r.Min, err = time.ParseDuration(low)
	r.Max, err2 = time.ParseDuration(high)
	if err != nil || err2 != nil || r.Min < 0 || r.Max < r.Min {
		return fmt.Errorf("range %q is not min-max", b)
	}
	return nil
}
