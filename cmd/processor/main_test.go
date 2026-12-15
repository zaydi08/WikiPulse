package main

import (
	"errors"
	"io"
	"slices"
	"testing"
	"time"

	"github.com/zaydi08/WikiPulse/internal/detect"
	"github.com/zaydi08/WikiPulse/internal/recorder"
	"github.com/zaydi08/WikiPulse/internal/wiki"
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

// Golden test on real data: all edits to 12 articles the live system flagged on
// 2026-12-15. If a detector change adds, loses or moves an alert, this fails.
func TestDetectsRecordedIncidents(t *testing.T) {
	var got []string
	for _, a := range replayIncidents(t, time.Time{}) {
		if a.Status == "opened" {
			got = append(got, a.Kind+" "+a.Title+" "+a.At.Format("15:04:05"))
		}
	}
	want := []string{
		"spike Graduation 02:26:37",
		"vandalism Word (disambiguation) 02:46:00",
		"spike Candidates of the 2027 New South Wales state election 02:48:57",
		"vandalism Perry Groves 03:17:40",
		"vandalism Blake Baker 03:26:39",
		"spike The Art of Seduction 03:30:51",
		"spike Flowery Branch High School 03:32:04",
		"spike The Voice (American TV series) season 30 03:59:00",
		"spike 2026 Jacksonville Jaguars season 04:11:07",
		"spike 2026 Pittsburgh Steelers season 04:13:02",
		"spike Dar-e-Nijaat 05:20:50",
		"spike Michael Caine 05:24:45",
		"vandalism Michael Caine 05:27:01",
		"vandalism Dar-e-Nijaat 05:44:57",
	}
	if !slices.Equal(got, want) {
		t.Errorf("alerts changed:\n got %q\nwant %q", got, want)
	}
}

// Why warmup re-reads everything: starting mid-incident with too little history
// gives the same incident a different ID, which shows up as a duplicate alert.
func TestShortWarmupWouldDuplicateAnIncident(t *testing.T) {
	ids := func(since time.Time) map[string]bool {
		m := map[string]bool{}
		for _, a := range replayIncidents(t, since) {
			m[a.AlertID] = true
		}
		return m
	}
	full := ids(time.Time{})
	fresh := 0
	for id := range ids(time.Date(2026, 12, 15, 5, 20, 0, 0, time.UTC)) {
		if !full[id] {
			fresh++
		}
	}
	if fresh == 0 {
		t.Skip("a short warmup no longer changes alert IDs; PROCESSOR_WARMUP could be lowered")
	}
	for id := range ids(time.Date(2026, 12, 14, 0, 0, 0, 0, time.UTC)) {
		if !full[id] {
			t.Errorf("full warmup produced an unknown alert %s", id)
		}
	}
}

func replayIncidents(t *testing.T, since time.Time) []detect.Alert {
	t.Helper()
	r, err := recorder.Open("../../testdata/incidents.jsonl.gz")
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	p := newPipeline(config{detect: detect.DefaultConfig(), conflict: detect.DefaultConflictConfig(), wikis: map[string]bool{"enwiki": true}})
	var out []detect.Alert
	for {
		rec, err := r.Next()
		if errors.Is(err, io.EOF) {
			return out
		}
		if err != nil {
			t.Fatal(err)
		}
		if rc, err := wiki.Parse(rec.Data); err != nil || rc.Meta.DT.Before(since) {
			continue
		}
		out = append(out, p.handle(rec.Data)...)
	}
}
