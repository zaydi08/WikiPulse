package checkpoint

import (
	"encoding/json"
	"testing"
	"time"
)

func TestLimitAge(t *testing.T) {
	const id = `[{"topic":"eqiad","partition":0,"timestamp":1798013777454},{"topic":"codfw","partition":0,"timestamp":1797917424081}]`
	stamps := func(id string) (out []int64) {
		var ps []struct{ Timestamp int64 }
		if err := json.Unmarshal([]byte(id), &ps); err != nil {
			t.Fatalf("result is not a valid id: %v", err)
		}
		for _, p := range ps {
			out = append(out, p.Timestamp)
		}
		return out
	}

	// Off for days: both data centres move up to the limit.
	oldest := time.UnixMilli(1798013777454).Add(48 * time.Hour)
	got, moved := LimitAge(id, oldest)
	for _, ts := range stamps(got) {
		if ts != oldest.UnixMilli() {
			t.Errorf("timestamp %d, want %d", ts, oldest.UnixMilli())
		}
	}
	if !moved {
		t.Error("moved = false after days off")
	}

	// Only the data centre that is too old moves.
	got, moved = LimitAge(id, time.UnixMilli(1798013777454).Add(-time.Hour))
	if s := stamps(got); s[0] != 1798013777454 || s[1] != 1798013777454-3_600_000 || !moved {
		t.Errorf("got %v, moved %v", s, moved)
	}

	// Nothing old, or not a format we know: untouched.
	for _, in := range []string{id, "", "opaque", `[{"topic":"eqiad","partition":0,"offset":12}]`} {
		if got, moved := LimitAge(in, time.UnixMilli(1)); got != in || moved {
			t.Errorf("LimitAge(%q) = %q, %v", in, got, moved)
		}
	}
}
