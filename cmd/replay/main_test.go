package main

import (
	"testing"

	"github.com/zaydi08/WikiPulse/internal/recorder"
	"github.com/zaydi08/WikiPulse/internal/wiki"
)

// Load-test copies must be valid, unique events, or dedup would silently shrink the load.
func TestVariantIsADistinctValidEvent(t *testing.T) {
	r, err := recorder.Open("../../testdata/recentchange_sample.jsonl.gz")
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	seen := map[string]bool{}
	for i := 0; i < 500; i++ {
		rec, err := r.Next()
		if err != nil {
			t.Fatal(err)
		}
		orig, err := wiki.Parse(rec.Data)
		if err != nil {
			t.Fatal(err)
		}
		seen[orig.Meta.ID] = true
		for c := 1; c < 8; c++ {
			v, err := wiki.Parse(variant(rec.Data, orig.Meta.ID, c))
			if err != nil {
				t.Fatalf("copy %d is not valid JSON: %v", c, err)
			}
			if seen[v.Meta.ID] || (orig.Title != "" && v.Title == orig.Title) || v.User != orig.User || !v.Meta.DT.Equal(orig.Meta.DT) {
				t.Fatalf("bad copy %d of %s: %+v", c, orig.Meta.ID, v)
			}
			seen[v.Meta.ID] = true
		}
	}
}
