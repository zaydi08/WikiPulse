// Package live keeps the "right now" view in Redis: what's trending this minute.
//
// Postgres is the system of record; Redis holds small, hot, constantly replaced
// data that the API and dashboard read many times per second.
//
// Keys:
//
//	trending:{wiki}        sorted set  member = title, score = editors*1000 + edits in the window
//	trending:{wiki}:meta   hash        title -> JSON with editors, z, spiking
//	trending:snapshot      string      the full latest snapshot JSON (cache, 60 s TTL)
package live

import (
	"context"
	"encoding/json"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/zaydi08/WikiPulse/internal/detect"
)

// Snapshot mirrors the processor's trending message.
type Snapshot struct {
	AsOf        time.Time            `json:"as_of"`
	GeneratedAt time.Time            `json:"generated_at"`
	Window      string               `json:"window"`
	Articles    []detect.ArticleRate `json:"articles"`
}

type Store struct{ R *redis.Client }

// New connects to "host:port" or "host:port/db" (load tests use their own db).
func New(addr string) *Store {
	host, dbPart, _ := strings.Cut(addr, "/")
	db, _ := strconv.Atoi(dbPart) // empty or invalid = 0, Redis's default
	return &Store{R: redis.NewClient(&redis.Options{Addr: host, DB: db})}
}

func TrendingKey(wiki string) string { return "trending:" + wiki }

// WriteTrending replaces the trending sets atomically: build each set under a
// temporary key, then RENAME over the live key. Readers never see a half-built
// list, and articles that dropped out disappear instead of lingering.
func (s *Store) WriteTrending(ctx context.Context, snap Snapshot, raw []byte) error {
	byWiki := map[string][]detect.ArticleRate{}
	for _, a := range snap.Articles {
		byWiki[a.Wiki] = append(byWiki[a.Wiki], a)
	}
	_, err := s.R.TxPipelined(ctx, func(p redis.Pipeliner) error {
		for w, arts := range byWiki {
			key, tmp := TrendingKey(w), TrendingKey(w)+":tmp"
			meta, metaTmp := key+":meta", key+":meta:tmp"
			p.Del(ctx, tmp, metaTmp)
			zs := make([]redis.Z, 0, len(arts))
			fields := make([]any, 0, 2*len(arts))
			for _, a := range arts {
				// Same order as the processor: distinct editors first, edits as tie-break.
				zs = append(zs, redis.Z{Score: float64(a.Editors)*1000 + float64(a.Edits), Member: a.Title})
				b, _ := json.Marshal(a)
				fields = append(fields, a.Title, b)
			}
			p.ZAdd(ctx, tmp, zs...)
			p.HSet(ctx, metaTmp, fields...)
			p.Rename(ctx, tmp, key)
			p.Rename(ctx, metaTmp, meta)
			p.Expire(ctx, key, 10*time.Minute) // if the pipeline stops, stale data ages out
			p.Expire(ctx, meta, 10*time.Minute)
		}
		p.Set(ctx, "trending:snapshot", raw, time.Minute)
		return nil
	})
	return err
}

// TopTrending reads the top n titles for a wiki, highest first.
func (s *Store) TopTrending(ctx context.Context, wiki string, n int64) ([]redis.Z, error) {
	return s.R.ZRevRangeWithScores(ctx, TrendingKey(wiki), 0, n-1).Result()
}
