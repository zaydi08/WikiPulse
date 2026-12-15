package live

import (
	"context"
	"encoding/json"
	"os"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/zaydi08/WikiPulse/internal/detect"
)

// Runs against a real Redis when WIKIPULSE_TEST_REDIS is set (e.g. localhost:6379).
// Uses logical database 15 so the live trending keys (db 0) are untouched.
func TestWriteTrendingReplacesAtomically(t *testing.T) {
	addr := os.Getenv("WIKIPULSE_TEST_REDIS")
	if addr == "" {
		t.Skip("WIKIPULSE_TEST_REDIS not set; skipping Redis integration test")
	}
	ctx := context.Background()
	s := &Store{R: redis.NewClient(&redis.Options{Addr: addr, DB: 15})}
	defer s.R.Close()
	s.R.FlushDB(ctx)

	write := func(arts ...detect.ArticleRate) {
		snap := Snapshot{AsOf: time.Now(), Articles: arts}
		raw, _ := json.Marshal(snap)
		if err := s.WriteTrending(ctx, snap, raw); err != nil {
			t.Fatal(err)
		}
	}
	write(detect.ArticleRate{Wiki: "enwiki", Title: "Old", Edits: 9}, detect.ArticleRate{Wiki: "enwiki", Title: "Hot", Edits: 4})
	write(detect.ArticleRate{Wiki: "enwiki", Title: "Hot", Edits: 7, Editors: 3}, detect.ArticleRate{Wiki: "enwiki", Title: "New", Edits: 2, Editors: 1})

	top, err := s.TopTrending(ctx, "enwiki", 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(top) != 2 || top[0].Member != "Hot" || top[0].Score != 3007 || top[1].Member != "New" {
		t.Fatalf("top = %+v; the second snapshot should fully replace the first", top)
	}
	if n, _ := s.R.HLen(ctx, TrendingKey("enwiki")+":meta").Result(); n != 2 {
		t.Errorf("meta hash has %d entries, want 2", n)
	}
}
