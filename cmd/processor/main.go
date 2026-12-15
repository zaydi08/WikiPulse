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
	"github.com/zaydi08/WikiPulse/internal/metrics"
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
	metricsAddr   string
	drain         bool
	detect        detect.Config
	conflict      detect.ConflictConfig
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
	flag.DurationVar(&cfg.warmup, "warmup", envDur("PROCESSOR_WARMUP", 24*time.Hour), "on start, re-read this much history to rebuild windows")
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
	cd := detect.DefaultConflictConfig()
	flag.IntVar(&cfg.conflict.EditWarMinReverts, "war-min-reverts", cd.EditWarMinReverts, "reverts between one pair (both directions) to call an edit war")
	flag.DurationVar(&cfg.conflict.EditWarWindow, "war-window", cd.EditWarWindow, "edit-war window")
	flag.IntVar(&cfg.conflict.VandalMinReverts, "vandal-min-reverts", cd.VandalMinReverts, "vandalism-cleanup reverts to call a vandalism burst")
	flag.DurationVar(&cfg.conflict.VandalWindow, "vandal-window", cd.VandalWindow, "vandalism-burst window")
	flag.StringVar(&cfg.metricsAddr, "metrics", env("METRICS_ADDR", ""), "serve Prometheus metrics here, e.g. :9100 (empty = off)")
	flag.BoolVar(&cfg.drain, "drain", false, "load tests: process everything in the topic, print throughput, exit")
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
	conf     *detect.ConflictDetector
	parsed   int64
	filtered int64
	bad      int64
}

func newPipeline(cfg config) *pipeline {
	return &pipeline{cfg: cfg, det: detect.New(cfg.detect), conf: detect.NewConflict(cfg.conflict)}
}

// handle runs one raw event through every detector and returns any alerts.
func (p *pipeline) handle(data []byte) []detect.Alert {
	rc, err := wiki.Parse(data)
	if err != nil {
		p.bad++
		return nil
	}
	p.parsed++
	if rc.IsCanary() || !rc.IsArticleEdit() || (len(p.cfg.wikis) > 0 && !p.cfg.wikis[rc.Wiki]) {
		p.filtered++
		return nil
	}
	rc.Meta.DT = clampFuture(rc.Meta.DT, time.Now())
	rv := rc.Revert()
	var out []detect.Alert
	if a, ok := p.det.Observe(detect.Edit{
		EventID: rc.Meta.ID, Wiki: rc.Wiki, Title: rc.Title,
		User: rc.User, Bot: rc.Bot, Time: rc.Meta.DT,
		IsRevert: rv.IsRevert, RevertedUser: rv.RevertedUser,
	}); ok {
		out = append(out, a)
	}
	out = append(out, p.conf.Observe(detect.ConflictEdit{
		EventID: rc.Meta.ID, Wiki: rc.Wiki, Title: rc.Title, User: rc.User, Bot: rc.Bot,
		Unregistered: wiki.IsUnregistered(rc.User), Time: rc.Meta.DT,
		IsRevert: rv.IsRevert, RevertedUser: rv.RevertedUser, Vandalism: rv.Vandalism,
	})...)
	return out
}

// clampFuture pulls impossible timestamps back to now. Wikimedia sometimes stamps
// an event minutes ahead. The detector's clock is the newest event time it has
// seen, so one such edit would expire every article's window at once.
func clampFuture(t, now time.Time) time.Time {
	if t.After(now.Add(time.Minute)) {
		return now
	}
	return t
}

// catchingUp is the backlog (records) above which the live view is paused.
const catchingUp = 2000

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

	metrics.Serve(ctx, cfg.metricsAddr, logger)
	lag := kafka.NewLagTracker("processor")
	var drain kafka.DrainTimer

	p := newPipeline(cfg)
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
			// While catching up, partitions are at different points in time, so "now"
			// is ahead of events still to come: don't expire or publish anything yet.
			if p.det.Now().IsZero() || lag.Total() > catchingUp {
				continue
			}
			p.conf.Sweep(p.det.Now())
			metrics.ArticlesTracked.Set(float64(p.det.Tracked()))
			snap := TrendingSnapshot{AsOf: p.det.Now(), GeneratedAt: time.Now().UTC(), Window: cfg.detect.Window.String(), Articles: p.det.Trending(cfg.trendingTop)}
			publish(kafka.TopicTrending, "trending", snap)
			continue
		case <-statsTick.C:
			eventLag := time.Since(p.det.Now()).Round(time.Second)
			logger.Info("throughput",
				"records_per_sec", fmt.Sprintf("%.1f", float64(records-lastRecords)/30),
				"articles_tracked", p.det.Tracked(), "spikes_opened", p.det.Stats.Alerts,
				"edit_wars", p.conf.Stats.EditWars, "vandal_bursts", p.conf.Stats.VandalBursts,
				"duplicates_skipped", p.det.Stats.Duplicates, "event_time_lag", eventLag)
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
			for _, a := range p.handle(r.Value) {
				publish(kafka.TopicDetections, a.AlertID, a)
				// Only shout about incidents since we started, not warmup replays.
				if a.Status == "opened" && a.At.After(start.Add(-cfg.detect.Window)) {
					logAlert(logger, a)
					metrics.Alerts.WithLabelValues(a.Kind).Inc()
					metrics.DetectDelay.Observe(time.Since(a.At).Seconds())
				}
			}
		})
		n := fetches.NumRecords()
		metrics.ConsumedRecords.WithLabelValues("processor").Add(float64(n))
		lag.Observe(fetches)
		if cfg.drain && drain.Done(n, lag.Total()) {
			if err := cl.Flush(ctx); err != nil {
				return err
			}
			drain.Report(logger, "processor")
			return nil
		}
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

	p := newPipeline(cfg)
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
		alerts := p.handle(rec.Data)
		if t := p.det.Now(); !t.IsZero() {
			if first.IsZero() {
				first = t
			}
			last = t
		}
		for _, a := range alerts {
			if out != nil {
				if err := out.Encode(a); err != nil {
					return err
				}
			}
			if a.Status == "opened" {
				logAlert(logger, a)
			}
		}
	}
	elapsed := time.Since(start)
	span := last.Sub(first)
	logger.Info("offline run complete",
		"records", records,
		"human_article_edits", p.det.Stats.Edits,
		"bot_edits_skipped", p.det.Stats.BotEdits,
		"spikes_opened", p.det.Stats.Alerts,
		"reverts_seen", p.conf.Stats.Reverts,
		"edit_wars_opened", p.conf.Stats.EditWars,
		"vandal_bursts_opened", p.conf.Stats.VandalBursts,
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
	if a.Kind == "spike" {
		logger.Info("SPIKE", "wiki", a.Wiki, "title", a.Title, "edits", a.Edits, "editors", a.Editors,
			"expected", a.Expected, "z", a.Z, "at", a.At.Format(time.RFC3339))
		return
	}
	logger.Info(strings.ToUpper(a.Kind), "wiki", a.Wiki, "title", a.Title, "reverts", a.Reverts,
		"participants", a.Participants, "at", a.At.Format(time.RFC3339))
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
