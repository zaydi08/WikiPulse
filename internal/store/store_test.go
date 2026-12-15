package store

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/zaydi08/WikiPulse/internal/detect"
	"github.com/zaydi08/WikiPulse/internal/recorder"
	"github.com/zaydi08/WikiPulse/internal/wiki"
)

// Integration tests run against a real Postgres (make up starts one). They create
// and use a separate database, wikipulse_test, so live data is never touched.
// Set WIKIPULSE_TEST_PG to the server URL, e.g.
// postgres://wikipulse:wikipulse@localhost:5432/postgres?sslmode=disable
func testDB(t *testing.T) *DB {
	t.Helper()
	admin := os.Getenv("WIKIPULSE_TEST_PG")
	if admin == "" {
		t.Skip("WIKIPULSE_TEST_PG not set; skipping Postgres integration test")
	}
	ctx := context.Background()
	conn, err := pgx.Connect(ctx, admin)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = conn.Exec(ctx, `DROP DATABASE IF EXISTS wikipulse_test WITH (FORCE)`)
	if _, err := conn.Exec(ctx, `CREATE DATABASE wikipulse_test`); err != nil {
		t.Fatal(err)
	}
	conn.Close(ctx)

	testURL := strings.Replace(admin, "/postgres?", "/wikipulse_test?", 1)
	db, err := Open(ctx, testURL)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(db.Close)
	if _, err := db.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	return db
}

func sampleRows(t *testing.T, limit int) []EditRow {
	t.Helper()
	r, err := recorder.Open("../../testdata/recentchange_sample.jsonl.gz")
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	var rows []EditRow
	for len(rows) < limit {
		rec, err := r.Next()
		if err != nil {
			break
		}
		rc, err := wiki.Parse(rec.Data)
		if err != nil {
			t.Fatal(err)
		}
		if row, ok := EditRowFrom(rc); ok {
			rows = append(rows, row)
		}
	}
	return rows
}

func TestMigrateIsIdempotent(t *testing.T) {
	db := testDB(t)
	applied, err := db.Migrate(context.Background())
	if err != nil || len(applied) != 0 {
		t.Fatalf("second Migrate applied %v, err %v", applied, err)
	}
}

func TestInsertEditsSkipsDuplicates(t *testing.T) {
	db := testDB(t)
	ctx := context.Background()
	rows := sampleRows(t, 500)
	n, err := db.InsertEdits(ctx, rows)
	if err != nil {
		t.Fatal(err)
	}
	if n != int64(len(rows)) {
		t.Fatalf("inserted %d of %d", n, len(rows))
	}
	// Kafka re-delivers the same batch after a crash: nothing new is written.
	n, err = db.InsertEdits(ctx, rows)
	if err != nil || n != 0 {
		t.Fatalf("re-insert wrote %d rows (err %v); want 0", n, err)
	}
	var count int
	if err := db.Pool.QueryRow(ctx, `SELECT count(*) FROM edits`).Scan(&count); err != nil || count != len(rows) {
		t.Fatalf("count = %d, err %v", count, err)
	}
}

func TestUpsertDetectionIsIdempotent(t *testing.T) {
	db := testDB(t)
	ctx := context.Background()
	t0 := time.Date(2026, 12, 15, 2, 0, 0, 0, time.UTC)
	a := detect.Alert{AlertID: "abc", Kind: "spike", Status: "opened", Wiki: "enwiki", Title: "X",
		StartedAt: t0, At: t0, Edits: 5, Editors: 3, Z: 6, PeakEdits: 5}

	for i := 0; i < 3; i++ { // the same message delivered three times
		if err := db.UpsertDetection(ctx, a); err != nil {
			t.Fatal(err)
		}
	}
	upd := a
	upd.Status, upd.At, upd.PeakEdits, upd.Z = "updated", t0.Add(time.Minute), 9, 8
	if err := db.UpsertDetection(ctx, upd); err != nil {
		t.Fatal(err)
	}
	// An old message arriving late must not roll the row back.
	if err := db.UpsertDetection(ctx, a); err != nil {
		t.Fatal(err)
	}

	var updates, peak int
	var z float64
	var last time.Time
	err := db.Pool.QueryRow(ctx, `SELECT updates, peak_edits, z, last_at FROM detections WHERE alert_id='abc'`).Scan(&updates, &peak, &z, &last)
	if err != nil {
		t.Fatal(err)
	}
	if updates != 1 || peak != 9 || z != 8 || !last.Equal(upd.At) {
		t.Errorf("row = updates %d peak %d z %v last %v; want 1, 9, 8, %v", updates, peak, z, last, upd.At)
	}
}

// Copies of one event must share a shard, and no row may be lost in the split.
func TestShardRowsKeepsDuplicatesTogether(t *testing.T) {
	rows := sampleRows(t, 1000)
	rows = append(rows, rows...)
	home, total := map[string]int{}, 0
	for i, sh := range shardRows(rows, 4) {
		total += len(sh)
		for _, r := range sh {
			if prev, ok := home[r.EventID]; ok && prev != i {
				t.Fatalf("event %s is in shards %d and %d", r.EventID, prev, i)
			}
			home[r.EventID] = i
		}
	}
	if total != len(rows) {
		t.Fatalf("shards hold %d rows, want %d", total, len(rows))
	}
}

func TestParallelInsertIsIdempotent(t *testing.T) {
	db := testDB(t)
	db.Writers = 4
	ctx := context.Background()
	base := sampleRows(t, 3000)
	rows := append(append([]EditRow{}, base...), base...) // every event twice in one batch
	if len(rows)/minShardRows < 2 {
		t.Fatalf("only %d rows: this would not use several writers", len(rows))
	}
	for run, want := range []int64{int64(len(base)), 0} {
		if n, err := db.InsertEdits(ctx, rows); err != nil || n != want {
			t.Fatalf("run %d inserted %d (err %v), want %d", run, n, err, want)
		}
	}
}

// Replicas that start together must not trip over each other's migrations.
func TestConcurrentMigrate(t *testing.T) {
	db := testDB(t)
	ctx := context.Background()
	if _, err := db.Pool.Exec(ctx, `DROP TABLE edits, detections, schema_migrations`); err != nil {
		t.Fatal(err)
	}
	errs := make(chan error, 3)
	for range 3 {
		go func() { _, err := db.Migrate(ctx); errs <- err }()
	}
	for range 3 {
		if err := <-errs; err != nil {
			t.Error(err)
		}
	}
}
