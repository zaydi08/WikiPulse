package main

import "time"

const (
	maxSkew     = 5 * time.Second // further ahead than this = suspicious
	gapConfirms = 50              // this many suspicious events in a row = a real gap
)

// pacer says when each recorded event is due. Wikimedia occasionally sends an
// event stamped minutes in the future; waiting for it would freeze the replay, so
// lone outliers are sent at once. If the stream really did jump (a pause while
// recording), the pacer skips the gap instead of sleeping through it.
type pacer struct {
	speed float64
	base  time.Time     // event time that maps to offset `shift`
	high  time.Time     // newest trusted event time
	shift time.Duration // replay time already used before base
	ahead int
}

// due returns how long after the start of the replay an event should be sent.
func (p *pacer) due(t time.Time) time.Duration {
	if p.base.IsZero() {
		p.base, p.high = t, t
	}
	if t.Sub(p.high) > maxSkew {
		if p.ahead++; p.ahead < gapConfirms {
			return p.at(p.high)
		}
		p.shift, p.base, p.high = p.at(p.high), t, t
	}
	p.ahead = 0
	if t.After(p.high) {
		p.high = t
	}
	return p.at(p.high)
}

func (p *pacer) at(t time.Time) time.Duration {
	return p.shift + time.Duration(float64(t.Sub(p.base))/p.speed)
}
