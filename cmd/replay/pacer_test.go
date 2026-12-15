package main

import (
	"testing"
	"time"
)

func TestPacer(t *testing.T) {
	t0 := time.Date(2026, 12, 15, 1, 25, 0, 0, time.UTC)
	p := &pacer{speed: 2}
	for _, c := range []struct {
		at   time.Duration
		want time.Duration
	}{
		{0, 0},
		{4 * time.Second, 2 * time.Second},
		{7 * time.Minute, 2 * time.Second}, // lone future timestamp: don't wait for it
		{3 * time.Second, 2 * time.Second}, // late event: send now
		{6 * time.Second, 3 * time.Second}, // pace continues as before
	} {
		if got := p.due(t0.Add(c.at)); got != c.want {
			t.Errorf("due(+%v) = %v, want %v", c.at, got, c.want)
		}
	}
	// A real gap in the recording is skipped, not slept through.
	var got time.Duration
	for i := 0; i < gapConfirms; i++ {
		got = p.due(t0.Add(time.Hour))
	}
	if got != 3*time.Second {
		t.Errorf("after a real gap due = %v, want 3s", got)
	}
	if got = p.due(t0.Add(time.Hour + 2*time.Second)); got != 4*time.Second {
		t.Errorf("pace after the gap = %v, want 4s", got)
	}
}
