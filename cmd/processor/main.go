// Command processor reads Wikipedia edits from Kafka, runs spike detection per
// article, and publishes alerts and a live trending list back to Kafka.
//
// Offline mode (-file) runs the exact same logic over a recording, as fast as
// the CPU allows. That's how we test on real data and measure max throughput.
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
	"strings"
	"syscall"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/zaydi08/WikiPulse/internal/detect"
	"github.com/zaydi08/WikiPulse/internal/kafka"
	"github.com/zaydi08/WikiPulse/internal/recorder"
	"github.com/zaydi08/WikiPulse/internal/wiki"
)

type config struct {
	brokers       []string
	group         string
	wikis         map[string]bool
	warmup        time.Duration
	trendingEvery time.Duration
	trendingTop   int
	file          string
	alertsOut     string
	detect        detect.Config
}

func main() {
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: logLevel()}))
	slog.SetDefault(logger)
	cfg := loadConfig()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var err error
	if cfg.file != "" {
		err = runFile(ctx, cfg, logger)
	} else {
		err = runKafka(ctx, cfg, logger)
	}
	if err != nil && !errors.Is(err, context.Canceled) {
		logger.Error("processor stopped", "err", err)
		os.Exit(1)
	}
}

func loadConfig() config {
	var cfg config
	var brokers, wikis string
	d := detect.DefaultConfig()
	flag.StringVar(&brokers, "brokers", env("WIKIPULSE_BROKERS", "localhost:19092"), "Kafka/Redpanda brokers")
	flag.StringVar(&cfg.group, "group", env("PROCESSOR_GROUP", "wikipulse-processor"), "consumer group id")
	flag.StringVar(&wikis, "wikis", env("PROCESSOR_WIKIS", "enwiki"), "comma-separated wikis to analyse (empty = all)")
	flag.DurationVar(&cfg.warmup, "warmup", envDur("PROCESSOR_WARMUP", 30*time.Minute), "on start, re-read this much history to rebuild windows")
	flag.DurationVar(&cfg.trendingEvery, "trending-every", envDur("TRENDING_EVERY", 5*time.Second), "how often to publish the trending list")
	flag.IntVar(&cfg.trendingTop, "trending-top", 25, "articles in the trending list")
	flag.StringVar(&cfg.file, "file", "", "offline mode: read this recording instead of Kafka")
	flag.StringVar(&cfg.alertsOut, "alerts-out", "", "offline mode: write alerts as JSONL here")
	flag.DurationVar(&cfg.detect.Window, "window", envDur("DETECT_WINDOW", d.Window), "sliding window")
	flag.DurationVar(&cfg.detect.BaselineTau, "baseline-tau", envDur("DETECT_BASELINE_TAU", d.BaselineTau), "baseline decay time constant")
	flag.IntVar(&cfg.detect.MinEdits, "min-edits", d.MinEdits, "min human edits in window")
	flag.IntVar(&cfg.detect.MinEditors, "min-editors", d.MinEditors, "min distinct editors in window")
	flag.Float64Var(&cfg.detect.MaxTopShare, "max-top-share", d.MaxTopShare, "max share of window edits by one editor")
	flag.Float64Var(&cfg.detect.ZThreshold, "z", d.ZThreshold, "z-score threshold")
	flag.DurationVar(&cfg.detect.Cooldown, "cooldown", d.Cooldown, "quiet time before a new alert can open")
	flag.Parse()
	cfg.brokers = kafka.Brokers(brokers)
	cfg.wikis = map[string]bool{}
	for _, w := range strings.Split(wikis, ",") {
		if w = strings.TrimSpace(w); w != "" {
			cfg.wikis[w] = true
		}
	}
	return cfg
}

// pipeline turns raw event JSON into detector input. Shared by both modes.
type pipeline struct {
	cfg      config
	det      *detect.Detector
	parsed   int64
	filtered int64
	bad      int64
}

func (p *pipeline) handle(data []byte) (detect.Alert, bool) {
	rc, err := wiki.Parse(data)
	if err != nil {
		p.bad++
		return detect.Alert{}, false
	}
	p.parsed++
	if rc.IsCanary() || !rc.IsArticleEdit() || (len(p.cfg.wikis) > 0 && !p.cfg.wikis[rc.Wiki]) {
		p.filtered++
		return detect.Alert{}, false
	}
	return p.det.Observe(detect.Edit{
		EventID: rc.Meta.ID, Wiki: rc.Wiki, Title: rc.Title,
		User: rc.User, Bot: rc.Bot, Time: rc.Meta.DT,
	})
}

// TrendingSnapshot is what the processor publishes every few seconds.
type TrendingSnapshot struct {
	AsOf        time.Time            `json:"as_of"`        // event time
	GeneratedAt time.Time            `json:"generated_at"` // wall clock
	Window      string               `json:"window"`
	Articles    []detect.ArticleRate `json:"articles"`
}

func runKafka(ctx context.Context, cfg config, logger *slog.Logger) error {
	start := time.Now()
	rewindTo := start.Add(-cfg.warmup).UnixMilli()
	cl, err := kgo.NewClient(append(kafka.ProducerOpts(),
		kgo.SeedBrokers(cfg.brokers...),
		kgo.ConsumerGroup(cfg.group),
		kgo.ConsumeTopics(kafka.TopicEdits),
		kgo.ConsumeResetOffset(kgo.NewOffset().AfterMilli(rewindTo)),
		// State lives in memory, so after any (re)assignment we re-read the last
		// `warmup` of history to rebuild windows. Alert IDs are deterministic, so
		// re-detected spikes are idempotent updates downstream, not duplicates.
		kgo.AdjustFetchOffsetsFn(func(_ context.Context, m map[string]map[int32]kgo.Offset) (map[string]map[int32]kgo.Offset, error) {
			for _, parts := range m {
				for p := range parts {
					parts[p] = kgo.NewOffset().AfterMilli(rewindTo).WithEpoch(-1)
				}
			}
			return m, nil
		}),
	)...)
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
	logger.Info("processor started", "brokers", cfg.brokers, "group", cfg.group, "wikis", keys(cfg.wikis), "warmup", cfg.warmup)

	p := &pipeline{cfg: cfg, det: detect.New(cfg.detect)}
	publish := func(topic, key string, v any) {
		b, _ := json.Marshal(v)
		cl.Produce(ctx, &kgo.Record{Topic: topic, Key: []byte(key), Value: b}, func(_ *kgo.Record, err error) {
			if err != nil && ctx.Err() == nil {
				logger.Error("publish failed", "topic", topic, "err", err)
			}
		})
	}

	trendTick := time.NewTicker(cfg.trendingEvery)
	defer trendTick.Stop()
	statsTick := time.NewTicker(30 * time.Second)
	defer statsTick.Stop()
	var records, lastRecords int64

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-trendTick.C:
			if p.det.Now().IsZero() {
				continue
			}
			snap := TrendingSnapshot{AsOf: p.det.Now(), GeneratedAt: time.Now().UTC(), Window: cfg.detect.Window.String(), Articles: p.det.Trending(cfg.trendingTop)}
			publish(kafka.TopicTrending, "trending", snap)
			continue
		case <-statsTick.C:
			lag := time.Since(p.det.Now()).Round(time.Second)
			logger.Info("throughput",
				"records_per_sec", fmt.Sprintf("%.1f", float64(records-lastRecords)/30),
				"articles_tracked", p.det.Tracked(), "alerts_opened", p.det.Stats.Alerts,
				"duplicates_skipped", p.det.Stats.Duplicates, "event_time_lag", lag)
			lastRecords = records
			continue
		default:
		}

		pollCtx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
		fetches := cl.PollFetches(pollCtx)
		cancel()
		if ctx.Err() != nil {
			return ctx.Err()
		}
		fetches.EachError(func(t string, part int32, err error) {
			if !errors.Is(err, context.DeadlineExceeded) {
				logger.Warn("fetch error", "topic", t, "partition", part, "err", err)
			}
		})
		fetches.EachRecord(func(r *kgo.Record) {
			records++
			if a, ok := p.handle(r.Value); ok {
				publish(kafka.TopicDetections, a.AlertID, a)
				// Only shout about spikes that happened since we started, not warmup replays.
				if a.Status == "opened" && a.At.After(start.Add(-cfg.detect.Window)) {
					logAlert(logger, a)
				}
			}
		})
	}
}

func runFile(ctx context.Context, cfg config, logger *slog.Logger) error {
	r, err := recorder.Open(cfg.file)
	if err != nil {
		return err
	}
	defer r.Close()
	var out *json.Encoder
	if cfg.alertsOut != "" {
		f, err := os.Create(cfg.alertsOut)
		if err != nil {
			return err
		}
		defer f.Close()
		out = json.NewEncoder(f)
	}

	p := &pipeline{cfg: cfg, det: detect.New(cfg.detect)}
	var records int64
	var first, last time.Time
	start := time.Now()
	for ctx.Err() == nil {
		rec, err := r.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return err
		}
		records++
		a, ok := p.handle(rec.Data)
		if t := p.det.Now(); !t.IsZero() {
			if first.IsZero() {
				first = t
			}
			last = t
		}
		if !ok {
			continue
		}
		if out != nil {
			if err := out.Encode(a); err != nil {
				return err
			}
		}
		if a.Status == "opened" {
			logAlert(logger, a)
		}
	}
	elapsed := time.Since(start)
	span := last.Sub(first)
	logger.Info("offline run complete",
		"records", records,
		"human_article_edits", p.det.Stats.Edits,
		"bot_edits_skipped", p.det.Stats.BotEdits,
		"alerts_opened", p.det.Stats.Alerts,
		"alert_updates", p.det.Stats.Updates,
		"stream_time_covered", span.Round(time.Second),
		"wall_time", elapsed.Round(time.Millisecond),
		"records_per_sec", fmt.Sprintf("%.0f", float64(records)/elapsed.Seconds()),
		"speedup_vs_realtime", fmt.Sprintf("%.0fx", span.Seconds()/elapsed.Seconds()))
	top := p.det.Trending(10)
	for i, a := range top {
		logger.Info("trending at end", "rank", i+1, "title", a.Title, "edits", a.Edits, "editors", a.Editors, "z", a.Z)
	}
	return ctx.Err()
}

func logAlert(logger *slog.Logger, a detect.Alert) {
	logger.Info("SPIKE", "wiki", a.Wiki, "title", a.Title, "edits", a.Edits, "editors", a.Editors,
		"expected", a.Expected, "z", a.Z, "at", a.At.Format(time.RFC3339))
}

func env(key, def string) string {
	if v, ok := os.LookupEnv(key); ok {
		return v
	}
	return def
}

func envDur(key string, def time.Duration) time.Duration {
	if v, ok := os.LookupEnv(key); ok {
		if d, err := time.ParseDuration(v); err == nil {
			return d
		}
	}
	return def
}

func logLevel() slog.Level {
	var l slog.Level
	if err := l.UnmarshalText([]byte(env("LOG_LEVEL", "info"))); err != nil {
		return slog.LevelInfo
	}
	return l
}

func keys(m map[string]bool) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	return out
}
