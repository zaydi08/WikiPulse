package sse

import (
	"math/rand/v2"
	"time"
)

// Backoff is capped exponential backoff with "full jitter":
// delay = random(0, min(Max, Base * 2^attempt)).
//
// Jitter matters when many clients drop at once (e.g. a server restart):
// without it they all reconnect at the same instant and knock it over again.
type Backoff struct {
	Base time.Duration
	Max  time.Duration
	// Rand returns a float in [0,1). Nil uses math/rand. Tests inject a fixed value.
	Rand func() float64
}

// DefaultBackoff: 0.5s, 1s, 2s, ... up to 30s.
func DefaultBackoff() Backoff { return Backoff{Base: 500 * time.Millisecond, Max: 30 * time.Second} }

// Delay returns how long to wait before retry number `attempt` (0-based).
func (b Backoff) Delay(attempt int) time.Duration {
	base, max := b.Base, b.Max
	if base <= 0 {
		base = 500 * time.Millisecond
	}
	if max <= 0 {
		max = 30 * time.Second
	}
	ceiling := max
	if attempt < 32 { // avoid overflowing the shift
		if d := base << attempt; d > 0 && d < max {
			ceiling = d
		}
	}
	r := b.Rand
	if r == nil {
		r = rand.Float64
	}
	// Keep a small floor so a 0 draw never causes a tight reconnect loop.
	floor := base / 2
	return floor + time.Duration(r()*float64(ceiling-floor))
}
