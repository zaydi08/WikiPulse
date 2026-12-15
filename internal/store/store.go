// Package store writes edits and detections to PostgreSQL/TimescaleDB.
//
// Every write is idempotent, so the Kafka consumer can safely re-process a batch
// after a crash (at-least-once delivery + idempotent writes = effectively once):
//   - edits:      INSERT ... ON CONFLICT (event_id, event_time) DO NOTHING
//   - detections: upsert keyed by alert_id that only moves forward in time
package store

import (
	"context"
	"embed"
	"encoding/json"
	"fmt"
	"hash/fnv"
	"io/fs"
	"sort"
	"strings"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"golang.org/x/sync/errgroup"

	"github.com/zaydi08/WikiPulse/internal/detect"
	"github.com/zaydi08/WikiPulse/internal/wiki"
)

//go:embed migrations/*.sql
var migrations embed.FS

// DB wraps a connection pool.
type DB struct {
	Pool *pgxpool.Pool
	// Writers is how many connections InsertEdits may use at once (0 or 1 = one).
	Writers int
}

// Open connects and waits (up to ctx) for Postgres to accept connections.
func Open(ctx context.Context, url string) (*DB, error) {
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		return nil, err
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, err
	}
	for {
		pctx, cancel := context.WithTimeout(ctx, 3*time.Second)
		err = pool.Ping(pctx)
		cancel()
		if err == nil {
			return &DB{Pool: pool}, nil
		}
		select {
		case <-ctx.Done():
			pool.Close()
			return nil, fmt.Errorf("postgres not reachable: %w", err)
		case <-time.After(time.Second):
		}
	}
}

func (db *DB) Close() { db.Pool.Close() }

// migrateLock is an arbitrary fixed number shared by every WikiPulse process.
const migrateLock = 7235001

// Migrate applies any migrations/NNN_*.sql not yet recorded, in order, each in
// its own transaction. Tiny on purpose: one table, one loop, no framework.
//
// Several services and replicas may start at once, so a Postgres advisory lock
// lets one migrate while the others wait and then find nothing left to do.
func (db *DB) Migrate(ctx context.Context) ([]string, error) {
	lock, err := db.Pool.Acquire(ctx)
	if err != nil {
		return nil, err
	}
	defer lock.Release()
	if _, err := lock.Exec(ctx, `SELECT pg_advisory_lock($1)`, migrateLock); err != nil {
		return nil, err
	}
	defer lock.Exec(context.WithoutCancel(ctx), `SELECT pg_advisory_unlock($1)`, migrateLock)

	if _, err := db.Pool.Exec(ctx, `CREATE TABLE IF NOT EXISTS schema_migrations (
		name text PRIMARY KEY, applied_at timestamptz NOT NULL DEFAULT now())`); err != nil {
		return nil, err
	}
	names, err := fs.Glob(migrations, "migrations/*.sql")
	if err != nil {
		return nil, err
	}
	sort.Strings(names)
	var applied []string
	for _, path := range names {
		name := strings.TrimPrefix(path, "migrations/")
		var exists bool
		if err := db.Pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM schema_migrations WHERE name=$1)`, name).Scan(&exists); err != nil {
			return applied, err
		}
		if exists {
			continue
		}
		sql, err := migrations.ReadFile(path)
		if err != nil {
			return applied, err
		}
		err = pgx.BeginFunc(ctx, db.Pool, func(tx pgx.Tx) error {
			if _, err := tx.Exec(ctx, string(sql)); err != nil {
				return err
			}
			_, err := tx.Exec(ctx, `INSERT INTO schema_migrations(name) VALUES ($1)`, name)
			return err
		})
		if err != nil {
			return applied, fmt.Errorf("migration %s: %w", name, err)
		}
		applied = append(applied, name)
	}
	return applied, nil
}

// EditRow is one row of the edits table.
type EditRow struct {
	EventID        string
	EventTime      time.Time
	Wiki, Title    string
	User           string
	Bot            bool
	Unregistered   bool
	Type           string
	RevID, RevPrev *int64
	LenOld, LenNew *int32
	IsRevert       bool
	RevertedUser   *string
	Comment        string
}

// EditRowFrom converts a parsed event. ok=false for events we don't store.
func EditRowFrom(rc wiki.RecentChange) (EditRow, bool) {
	if rc.IsCanary() || !rc.IsArticleEdit() || rc.Meta.ID == "" {
		return EditRow{}, false
	}
	r := EditRow{
		EventID: rc.Meta.ID, EventTime: rc.Meta.DT, Wiki: rc.Wiki, Title: rc.Title,
		User: rc.User, Bot: rc.Bot, Unregistered: wiki.IsUnregistered(rc.User),
		Type: rc.Type, Comment: rc.Comment,
	}
	if rc.Revision != nil {
		r.RevID, r.RevPrev = &rc.Revision.New, &rc.Revision.Old
	}
	if rc.Length != nil {
		o, n := int32(rc.Length.Old), int32(rc.Length.New)
		r.LenOld, r.LenNew = &o, &n
	}
	if rv := rc.Revert(); rv.IsRevert {
		r.IsRevert = true
		if rv.RevertedUser != "" {
			u := rv.RevertedUser
			r.RevertedUser = &u
		}
	}
	return r, true
}

var editColumns = []string{"event_id", "event_time", "wiki", "title", "user_name", "is_bot",
	"is_unregistered", "edit_type", "rev_id", "rev_parent", "len_old", "len_new",
	"is_revert", "reverted_user", "comment"}

// minShardRows: below this, one transaction is cheaper than several, so live
// traffic (a few rows at a time) keeps using a single writer.
const minShardRows = 500

// InsertEdits bulk-loads rows and skips ones already stored, using up to
// db.Writers connections at once. Returns rows actually inserted.
//
// Each shard is its own transaction, so on error some shards may already be
// committed. That is safe here: the caller doesn't commit its Kafka offsets, the
// batch is delivered again, and the rows already written are skipped.
func (db *DB) InsertEdits(ctx context.Context, rows []EditRow) (int64, error) {
	if len(rows) == 0 {
		return 0, nil
	}
	shards := shardRows(rows, max(1, min(db.Writers, len(rows)/minShardRows)))
	if len(shards) == 1 {
		return db.insertShard(ctx, shards[0])
	}
	var total atomic.Int64
	g, gctx := errgroup.WithContext(ctx)
	for _, sh := range shards {
		g.Go(func() error {
			n, err := db.insertShard(gctx, sh)
			total.Add(n)
			return err
		})
	}
	err := g.Wait()
	return total.Load(), err
}

// shardRows splits rows by event ID. Copies of one event always share a shard:
// two transactions inserting the same key wait on each other, and with several
// shared keys in different orders that becomes a deadlock.
func shardRows(rows []EditRow, n int) [][]EditRow {
	if n <= 1 {
		return [][]EditRow{rows}
	}
	out := make([][]EditRow, n)
	for _, r := range rows {
		h := fnv.New32a()
		h.Write([]byte(r.EventID))
		i := h.Sum32() % uint32(n)
		out[i] = append(out[i], r)
	}
	return out
}

// insertShard uses COPY into a temp table (the fastest way to get many rows into
// Postgres), then one INSERT ... SELECT ... ON CONFLICT DO NOTHING. The temp table
// belongs to the connection and is emptied at commit, so it is created once per
// connection instead of once per batch.
func (db *DB) insertShard(ctx context.Context, rows []EditRow) (int64, error) {
	if len(rows) == 0 {
		return 0, nil
	}
	var inserted int64
	err := pgx.BeginFunc(ctx, db.Pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `CREATE TEMP TABLE IF NOT EXISTS edits_in (LIKE edits INCLUDING DEFAULTS) ON COMMIT DELETE ROWS`); err != nil {
			return err
		}
		_, err := tx.CopyFrom(ctx, pgx.Identifier{"edits_in"}, editColumns, pgx.CopyFromSlice(len(rows), func(i int) ([]any, error) {
			r := rows[i]
			return []any{r.EventID, r.EventTime, r.Wiki, r.Title, r.User, r.Bot, r.Unregistered, r.Type,
				r.RevID, r.RevPrev, r.LenOld, r.LenNew, r.IsRevert, r.RevertedUser, r.Comment}, nil
		}))
		if err != nil {
			return err
		}
		tag, err := tx.Exec(ctx, `INSERT INTO edits SELECT * FROM edits_in ON CONFLICT DO NOTHING`)
		inserted = tag.RowsAffected()
		return err
	})
	return inserted, err
}

// UpsertDetection stores an alert. Re-delivering the same message is a no-op;
// a newer update for the same incident raises last_at/peaks and bumps `updates`.
func (db *DB) UpsertDetection(ctx context.Context, a detect.Alert) error {
	payload, err := json.Marshal(a)
	if err != nil {
		return err
	}
	_, err = db.Pool.Exec(ctx, `
		INSERT INTO detections (alert_id, kind, wiki, title, started_at, last_at,
			peak_edits, editors, expected, z, reverts, participants, payload)
		VALUES ($1,$2,$3,$4,$5,$6, NULLIF($7,0), NULLIF($8,0), NULLIF($9,0::float8), NULLIF($10,0::float8), NULLIF($11,0), $12, $13)
		ON CONFLICT (alert_id) DO UPDATE SET
			last_at      = EXCLUDED.last_at,
			peak_edits   = GREATEST(detections.peak_edits, EXCLUDED.peak_edits),
			editors      = GREATEST(detections.editors, EXCLUDED.editors),
			z            = GREATEST(detections.z, EXCLUDED.z),
			reverts      = GREATEST(detections.reverts, EXCLUDED.reverts),
			participants = COALESCE(EXCLUDED.participants, detections.participants),
			payload      = EXCLUDED.payload,
			updates      = detections.updates + 1
		WHERE EXCLUDED.last_at > detections.last_at`,
		a.AlertID, a.Kind, a.Wiki, a.Title, a.StartedAt, a.At,
		a.PeakEdits, a.Editors, a.Expected, a.Z, a.Reverts, a.Participants, payload)
	return err
}
