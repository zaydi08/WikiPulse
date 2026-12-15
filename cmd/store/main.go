// Command store consumes Kafka and persists everything:
//
//	wiki.recentchange -> Postgres edits      (batched COPY, duplicates skipped)
//	wiki.detections   -> Postgres detections (idempotent upsert)
//	wiki.trending     -> Redis sorted sets   (atomic replace)
//
// Offsets are committed only AFTER the database transaction commits. If we crash
// in between, Kafka re-delivers the batch and the idempotent writes absorb it.
// That's "at-least-once delivery + idempotent writes".
//
// -load FILE bulk-loads a recording straight into Postgres (for demos/benchmarks).
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"slices"
	"sync"
	"syscall"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/zaydi08/WikiPulse/internal/detect"
	"github.com/zaydi08/WikiPulse/internal/kafka"
	"github.com/zaydi08/WikiPulse/internal/live"
	"github.com/zaydi08/WikiPulse/internal/metrics"
	"github.com/zaydi08/WikiPulse/internal/recorder"
	"github.com/zaydi08/WikiPulse/internal/store"
	"github.com/zaydi08/WikiPulse/internal/wiki"
)

func main() {
	brokers := flag.String("brokers", env("WIKIPULSE_BROKERS", "localhost:19092"), "Kafka/Redpanda brokers")
	pgURL := flag.String("pg", env("DATABASE_URL", "postgres://wikipulse:wikipulse@localhost:5432/wikipulse?sslmode=disable"), "Postgres URL")
	redisAddr := flag.String("redis", env("REDIS_ADDR", "localhost:6379"), "Redis address")
	group := flag.String("group", env("STORE_GROUP", "wikipulse-store"), "consumer group")
	maxBatch := flag.Int("batch", 10000, "max records per poll")
	writers := flag.Int("writers", 4, "parallel decoders and Postgres writers for large batches")
	load := flag.String("load", "", "bulk-load this recording into Postgres and exit")
	metricsAddr := flag.String("metrics", env("METRICS_ADDR", ""), "serve Prometheus metrics here, e.g. :9100 (empty = off)")
	drain := flag.Bool("drain", false, "load tests: store everything in the topics, print throughput, exit")
	flag.Parse()

	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	metrics.Serve(ctx, *metricsAddr, logger)
	if err := run(ctx, logger, *brokers, *pgURL, *redisAddr, *group, *maxBatch, *writers, *load, *drain); err != nil && !errors.Is(err, context.Canceled) {
		logger.Error("store stopped", "err", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, logger *slog.Logger, brokers, pgURL, redisAddr, group string, maxBatch, writers int, load string, drain bool) error {
	db, err := store.Open(ctx, pgURL)
	if err != nil {
		return err
	}
	defer db.Close()
	db.Writers = writers
	applied, err := db.Migrate(ctx)
	if err != nil {
		return err
	}
	logger.Info("database ready", "migrations_applied", applied)

	if load != "" {
		return loadFile(ctx, logger, db, load, maxBatch)
	}

	rd := live.New(redisAddr)
	defer rd.R.Close()
	if err := rd.R.Ping(ctx).Err(); err != nil {
		return fmt.Errorf("redis: %w", err)
	}

	cl, err := kgo.NewClient(
		kgo.SeedBrokers(kafka.Brokers(brokers)...),
		kgo.ConsumerGroup(group),
		kgo.ConsumeTopics(kafka.TopicEdits, kafka.TopicDetections, kafka.TopicTrending),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.DisableAutoCommit(),    // we commit after the DB commit, never before
		kgo.BlockRebalanceOnPoll(), // no partition moves between our write and our commit
	)
	if err != nil {
		return err
	}
	defer cl.Close()
	if err := kafka.WaitReady(ctx, cl); err != nil {
		return err
	}
	if err := kafka.EnsureTopics(ctx, cl, 6); err != nil {
		return err
	}
	logger.Info("store consuming", "group", group)

	var totalEdits, totalInserted, totalDetections int64
	lag := kafka.NewLagTracker("store")
	var timer kafka.DrainTimer
	statsTick := time.NewTicker(30 * time.Second)
	defer statsTick.Stop()
	for {
		select {
		case <-statsTick.C:
			logger.Info("stored", "edits_seen", totalEdits, "edits_inserted", totalInserted, "detections_upserted", totalDetections)
		default:
		}
		pollCtx, cancel := ctx, context.CancelFunc(func() {})
		if drain { // wake up even when the topics are empty, to notice we're done
			pollCtx, cancel = context.WithTimeout(ctx, 500*time.Millisecond)
		}
		fetches := cl.PollRecords(pollCtx, maxBatch)
		cancel()
		if ctx.Err() != nil {
			return ctx.Err()
		}
		fetches.EachError(func(t string, p int32, err error) {
			if !errors.Is(err, context.DeadlineExceeded) {
				logger.Warn("fetch error", "topic", t, "partition", p, "err", err)
			}
		})

		var edits [][]byte
		var alerts []detect.Alert
		var latestTrend []byte
		fetches.EachRecord(func(r *kgo.Record) {
			switch r.Topic {
			case kafka.TopicEdits:
				totalEdits++
				edits = append(edits, r.Value)
			case kafka.TopicDetections:
				var a detect.Alert
				if json.Unmarshal(r.Value, &a) == nil && a.AlertID != "" {
					alerts = append(alerts, a)
				}
			case kafka.TopicTrending:
				latestTrend = r.Value // only the newest snapshot matters
			}
		})

		rows := decodeEdits(edits, writers)

		writeStart := time.Now()
		err := func() error {
			n, err := db.InsertEdits(ctx, rows)
			if err != nil {
				return fmt.Errorf("insert edits: %w", err)
			}
			totalInserted += n
			metrics.RowsInserted.Add(float64(n))
			for _, a := range alerts {
				if err := db.UpsertDetection(ctx, a); err != nil {
					return fmt.Errorf("upsert detection: %w", err)
				}
				totalDetections++
			}
			if latestTrend != nil {
				var snap live.Snapshot
				if err := json.Unmarshal(latestTrend, &snap); err == nil {
					if err := rd.WriteTrending(ctx, snap, latestTrend); err != nil {
						return fmt.Errorf("redis trending: %w", err)
					}
				}
			}
			return nil
		}()
		writeTook := time.Since(writeStart)
		if err != nil {
			// Don't commit: stop, restart (compose restarts us), and re-process the batch.
			cl.AllowRebalance()
			return err
		}
		if err := cl.CommitUncommittedOffsets(ctx); err != nil && ctx.Err() == nil {
			logger.Warn("commit offsets", "err", err) // safe: re-delivery is idempotent
		}
		cl.AllowRebalance()

		n := fetches.NumRecords()
		metrics.ConsumedRecords.WithLabelValues("store").Add(float64(n))
		if len(rows) > 0 {
			metrics.BatchRows.Observe(float64(len(rows)))
			metrics.WriteSeconds.Observe(writeTook.Seconds())
			now := time.Now()
			for i := range rows {
				metrics.StoreDelay.Observe(now.Sub(rows[i].EventTime).Seconds())
			}
		}
		lag.Observe(fetches)
		if drain && timer.Done(n, lag.Total()) {
			timer.Report(logger, "store")
			return nil
		}
	}
}

// decodeEdits parses raw events into rows on up to `workers` goroutines. Each one
// handles a contiguous slice, so the result keeps Kafka's order.
func decodeEdits(raw [][]byte, workers int) []store.EditRow {
	const minPerWorker = 500 // live batches are tiny: don't spawn goroutines for them
	workers = max(1, min(workers, len(raw)/minPerWorker))
	parts := make([][]store.EditRow, workers)
	var wg sync.WaitGroup
	for w := range workers {
		wg.Go(func() {
			for _, b := range raw[w*len(raw)/workers : (w+1)*len(raw)/workers] {
				rc, err := wiki.Parse(b)
				if err != nil {
					continue
				}
				if row, ok := store.EditRowFrom(rc); ok {
					parts[w] = append(parts[w], row)
				}
			}
		})
	}
	wg.Wait()
	return slices.Concat(parts...)
}

func loadFile(ctx context.Context, logger *slog.Logger, db *store.DB, path string, batch int) error {
	r, err := recorder.Open(path)
	if err != nil {
		return err
	}
	defer r.Close()
	start := time.Now()
	var rows []store.EditRow
	var read, inserted int64
	flush := func() error {
		n, err := db.InsertEdits(ctx, rows)
		inserted += n
		rows = rows[:0]
		return err
	}
	for {
		rec, err := r.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return err
		}
		read++
		rc, err := wiki.Parse(rec.Data)
		if err != nil {
			continue
		}
		if row, ok := store.EditRowFrom(rc); ok {
			rows = append(rows, row)
		}
		if len(rows) >= batch {
			if err := flush(); err != nil {
				return err
			}
		}
	}
	if err := flush(); err != nil {
		return err
	}
	el := time.Since(start)
	logger.Info("load complete", "file", path, "events_read", read, "rows_inserted", inserted,
		"elapsed", el.Round(time.Millisecond), "rows_per_sec", fmt.Sprintf("%.0f", float64(inserted)/el.Seconds()))
	return nil
}

func env(k, def string) string {
	if v, ok := os.LookupEnv(k); ok {
		return v
	}
	return def
}
