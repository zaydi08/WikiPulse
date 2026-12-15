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
	"syscall"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/zaydi08/WikiPulse/internal/detect"
	"github.com/zaydi08/WikiPulse/internal/kafka"
	"github.com/zaydi08/WikiPulse/internal/live"
	"github.com/zaydi08/WikiPulse/internal/recorder"
	"github.com/zaydi08/WikiPulse/internal/store"
	"github.com/zaydi08/WikiPulse/internal/wiki"
)

func main() {
	brokers := flag.String("brokers", env("WIKIPULSE_BROKERS", "localhost:19092"), "Kafka/Redpanda brokers")
	pgURL := flag.String("pg", env("DATABASE_URL", "postgres://wikipulse:wikipulse@localhost:5432/wikipulse?sslmode=disable"), "Postgres URL")
	redisAddr := flag.String("redis", env("REDIS_ADDR", "localhost:6379"), "Redis address")
	group := flag.String("group", env("STORE_GROUP", "wikipulse-store"), "consumer group")
	maxBatch := flag.Int("batch", 2000, "max records per poll/transaction")
	load := flag.String("load", "", "bulk-load this recording into Postgres and exit")
	flag.Parse()

	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := run(ctx, logger, *brokers, *pgURL, *redisAddr, *group, *maxBatch, *load); err != nil && !errors.Is(err, context.Canceled) {
		logger.Error("store stopped", "err", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, logger *slog.Logger, brokers, pgURL, redisAddr, group string, maxBatch int, load string) error {
	db, err := store.Open(ctx, pgURL)
	if err != nil {
		return err
	}
	defer db.Close()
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
	statsTick := time.NewTicker(30 * time.Second)
	defer statsTick.Stop()
	for {
		select {
		case <-statsTick.C:
			logger.Info("stored", "edits_seen", totalEdits, "edits_inserted", totalInserted, "detections_upserted", totalDetections)
		default:
		}
		fetches := cl.PollRecords(ctx, maxBatch)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		fetches.EachError(func(t string, p int32, err error) { logger.Warn("fetch error", "topic", t, "partition", p, "err", err) })

		var rows []store.EditRow
		var alerts []detect.Alert
		var latestTrend []byte
		fetches.EachRecord(func(r *kgo.Record) {
			switch r.Topic {
			case kafka.TopicEdits:
				totalEdits++
				rc, err := wiki.Parse(r.Value)
				if err != nil {
					return
				}
				if row, ok := store.EditRowFrom(rc); ok {
					rows = append(rows, row)
				}
			case kafka.TopicDetections:
				var a detect.Alert
				if json.Unmarshal(r.Value, &a) == nil && a.AlertID != "" {
					alerts = append(alerts, a)
				}
			case kafka.TopicTrending:
				latestTrend = r.Value // only the newest snapshot matters
			}
		})

		err := func() error {
			n, err := db.InsertEdits(ctx, rows)
			if err != nil {
				return fmt.Errorf("insert edits: %w", err)
			}
			totalInserted += n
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
		if err != nil {
			// Don't commit: stop, restart (compose restarts us), and re-process the batch.
			cl.AllowRebalance()
			return err
		}
		if err := cl.CommitUncommittedOffsets(ctx); err != nil && ctx.Err() == nil {
			logger.Warn("commit offsets", "err", err) // safe: re-delivery is idempotent
		}
		cl.AllowRebalance()
	}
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
