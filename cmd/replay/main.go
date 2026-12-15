// Command replay publishes a recorded stream into Kafka, either at the original
// pace (-speed 1), N times faster (-speed 50), or as fast as possible (-speed 0).
//
// It's how we demo without depending on live traffic, load-test the processor,
// and run integration tests in CI with identical data every time.
package main

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"strconv"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/zaydi08/WikiPulse/internal/kafka"
	"github.com/zaydi08/WikiPulse/internal/recorder"
	"github.com/zaydi08/WikiPulse/internal/wiki"
)

func main() {
	brokers := flag.String("brokers", envOr("WIKIPULSE_BROKERS", "localhost:19092"), "Kafka/Redpanda brokers")
	file := flag.String("file", "testdata/recentchange_sample.jsonl.gz", "recording to replay")
	speed := flag.Float64("speed", 0, "pace multiplier vs. real time (0 = as fast as possible)")
	topic := flag.String("topic", kafka.TopicEdits, "destination topic")
	copies := flag.Int("copies", 1, "load tests: publish each event N times as N different articles (simulates N× the traffic)")
	flag.Parse()

	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, logger, kafka.Brokers(*brokers), *file, *topic, *speed, max(1, *copies)); err != nil && !errors.Is(err, context.Canceled) {
		logger.Error("replay failed", "err", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, logger *slog.Logger, brokers []string, file, topic string, speed float64, copies int) error {
	cl, err := kgo.NewClient(append(kafka.ProducerOpts(), kgo.SeedBrokers(brokers...))...)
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
	r, err := recorder.Open(file)
	if err != nil {
		return err
	}
	defer r.Close()

	var sent, failed atomic.Int64
	pace := &pacer{speed: speed}
	start := time.Now()
	for ctx.Err() == nil {
		rec, err := r.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return err
		}
		rc, err := wiki.Parse(rec.Data)
		if err != nil || rc.IsCanary() {
			continue
		}
		if speed > 0 {
			due := start.Add(pace.due(rc.Meta.DT))
			if wait := time.Until(due); wait > 0 {
				select {
				case <-ctx.Done():
				case <-time.After(wait):
				}
			}
		}
		for c := 0; c < copies; c++ {
			key, value := rc.Wiki+":"+rc.Title, []byte(rec.Data)
			if c > 0 {
				key, value = fmt.Sprintf("%s:L%d %s", rc.Wiki, c, rc.Title), variant(value, rc.Meta.ID, c)
			}
			cl.Produce(ctx, &kgo.Record{Topic: topic, Key: []byte(key), Value: value}, func(_ *kgo.Record, err error) {
				if err != nil {
					if failed.Add(1) == 1 {
						logger.Error("produce failed (first error shown)", "err", err)
					}
					return
				}
				sent.Add(1)
			})
		}
	}
	if err := cl.Flush(ctx); err != nil {
		return err
	}
	elapsed := time.Since(start)
	logger.Info("replay complete", "file", file, "sent", sent.Load(), "failed", failed.Load(),
		"elapsed", elapsed.Round(time.Millisecond),
		"records_per_sec", fmt.Sprintf("%.0f", float64(sent.Load())/elapsed.Seconds()))
	return ctx.Err()
}

// variant makes copy c of an event look like a different edit to a different
// article: a new unique ID (else dedup would drop it) and a prefixed title.
func variant(data []byte, id string, c int) []byte {
	if len(id) > 8 {
		if n, err := strconv.ParseUint(id[:8], 16, 32); err == nil {
			newID := fmt.Sprintf("%08x%s", uint32(n)^uint32(c)*0x9E3779B1, id[8:])
			data = bytes.Replace(data, []byte(id), []byte(newID), 1)
		}
	}
	return bytes.Replace(data, []byte(`"title":"`), fmt.Appendf(nil, `"title":"L%d `, c), 1)
}

func envOr(k, def string) string {
	if v, ok := os.LookupEnv(k); ok {
		return v
	}
	return def
}
