package main

import (
	"testing"
	"time"
)

func TestClampFuture(t *testing.T) {
	now := time.Date(2026, 12, 15, 1, 25, 0, 0, time.UTC)
	for _, c := range []struct{ in, want time.Duration }{
		{-time.Hour, -time.Hour},             // old events keep their time (catch-up, replays)
		{10 * time.Second, 10 * time.Second}, // ordinary clock skew is left alone
		{7 * time.Minute, 0},                 // impossible: pulled back to now
	} {
		if got := clampFuture(now.Add(c.in), now); !got.Equal(now.Add(c.want)) {
			t.Errorf("clampFuture(now%+v) = %v", c.in, got)
		}
	}
}
