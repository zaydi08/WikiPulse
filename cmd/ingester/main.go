// Command ingester connects to Wikimedia's live "recentchange" stream, prints
// article edits as they happen, and can record the raw stream to a file.
//
// Phase 1: print + record. Phase 2 adds publishing every event to Kafka/Redpanda.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"runtime"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/zaydi08/WikiPulse/internal/checkpoint"
	"github.com/zaydi08/WikiPulse/internal/kafka"
	"github.com/zaydi08/WikiPulse/internal/metrics"
	"github.com/zaydi08/WikiPulse/internal/recorder"
	"github.com/zaydi08/WikiPulse/internal/sse"
	"github.com/zaydi08/WikiPulse/internal/wiki"
)

const version = "0.1.0"

// errDone stops the stream cleanly once a recording reaches its target size.
var errDone = errors.New("done")

type config struct {
	streamURL      string
	contact        string
	wikis          map[string]bool // which wikis to print; empty = all
	checkpointPath string
	maxCatchup     time.Duration
	recordPath     string
	recordMax      int
	duration       time.Duration
	quiet          bool
	idleTimeout    time.Duration
	statsEvery     time.Duration
	brokers        []string
	partitions     int
	metricsAddr    string
	recordArticles bool
	until          time.Time
}

func main() {
	cfg := loadConfig()
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: logLevel()}))
	slog.SetDefault(logger)

	if err := run(cfg, logger); err != nil {
		logger.Error("ingester stopped", "err", err)
		os.Exit(1)
	}
}

func loadConfig() config {
	var cfg config
	var wikis, brokers string
	flag.StringVar(&cfg.streamURL, "url", env("WIKIPULSE_STREAM_URL", "https://stream.wikimedia.org/v2/stream/recentchange"), "EventStreams URL")
	flag.StringVar(&cfg.contact, "contact", env("WIKIPULSE_CONTACT", "https://github.com/zaydi08/WikiPulse"), "contact URL or email for the User-Agent (Wikimedia policy)")
	flag.StringVar(&wikis, "wikis", env("WIKIPULSE_WIKIS", "enwiki"), "comma-separated wikis to print, e.g. enwiki,dewiki (empty = all)")
	flag.StringVar(&cfg.checkpointPath, "checkpoint", env("WIKIPULSE_CHECKPOINT", "data/ingester.checkpoint"), "file storing the last event id (empty = don't resume)")
	flag.DurationVar(&cfg.maxCatchup, "max-catchup", envDur("WIKIPULSE_MAX_CATCHUP", 0), "after a long time off, replay at most this much missed history, then go live (0 = replay everything)")
	flag.StringVar(&cfg.recordPath, "record", "", "write every raw event to this JSONL file (.gz to compress)")
	flag.IntVar(&cfg.recordMax, "max", 0, "stop after recording this many events (0 = no limit)")
	flag.DurationVar(&cfg.duration, "duration", 0, "stop after this long, e.g. 5m (0 = run until Ctrl+C)")
	flag.BoolVar(&cfg.quiet, "quiet", false, "don't print individual edits")
	flag.DurationVar(&cfg.idleTimeout, "idle-timeout", 30*time.Second, "reconnect if the stream is silent this long")
	flag.DurationVar(&cfg.statsEvery, "stats-every", 10*time.Second, "how often to log throughput")
	flag.StringVar(&brokers, "brokers", env("WIKIPULSE_BROKERS", ""), "Kafka/Redpanda brokers, e.g. localhost:19092 (empty = don't publish)")
	flag.IntVar(&cfg.partitions, "partitions", 6, "partitions to create for new topics")
	flag.StringVar(&cfg.metricsAddr, "metrics", env("METRICS_ADDR", ""), "serve Prometheus metrics here, e.g. :9100 (empty = off)")
	flag.BoolVar(&cfg.recordArticles, "record-articles", false, "record only article edits on the -wikis wikis (much smaller files)")
	flag.Func("until", "record nothing at or after this RFC 3339 time, and stop once the stream is past it (for backfills with ?since= in -url)", func(v string) (err error) {
		cfg.until, err = time.Parse(time.RFC3339, v)
		return err
	})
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

// userAgent follows the Wikimedia User-Agent policy format:
// "<client>/<version> (<contact>) <library>/<version>", with "bot" for automated clients.
func userAgent(contact string) string {
	return fmt.Sprintf("WikiPulse-bot/%s (%s) Go-net-http/%s", version, contact, strings.TrimPrefix(runtime.Version(), "go"))
}

type stats struct {
	events, articleEdits, canaries, badJSON, recorded, published atomic.Int64
}

func run(cfg config, logger *slog.Logger) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if cfg.duration > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, cfg.duration)
		defer cancel()
	}

	client := &sse.Client{
		URL:         cfg.streamURL,
		UserAgent:   userAgent(cfg.contact),
		Logger:      logger,
		Backoff:     sse.DefaultBackoff(),
		IdleTimeout: cfg.idleTimeout,
	}

	// Resume from the last run, but only if we're not making a fresh recording.
	if cfg.checkpointPath != "" && cfg.recordPath == "" {
		id, err := checkpoint.Load(cfg.checkpointPath)
		if err != nil {
			return fmt.Errorf("load checkpoint: %w", err)
		}
		if id != "" {
			if cfg.maxCatchup > 0 {
				oldest := time.Now().Add(-cfg.maxCatchup)
				var moved bool
				if id, moved = checkpoint.LimitAge(id, oldest); moved {
					logger.Warn("saved position is old; skipping ahead to get back to live sooner", "not_replaying_before", oldest.UTC())
				}
			}
			logger.Info("resuming from checkpoint", "last_event_id", id)
			client.SetLastEventID(id)
		}
	}

	var rec *recorder.Writer
	if cfg.recordPath != "" {
		var err error
		if rec, err = recorder.Create(cfg.recordPath); err != nil {
			return fmt.Errorf("create recording: %w", err)
		}
		logger.Info("recording raw stream", "path", cfg.recordPath, "max_events", cfg.recordMax)
	}

	// Where is it safe to resume from? Without Kafka: the last event we saw.
	// With Kafka: the last event Kafka has durably acked, with all before it.
	position := client.LastEventID
	var (
		producer   *kgo.Client
		acks       *kafka.AckTracker
		produceErr = make(chan error, 1)
	)
	if len(cfg.brokers) > 0 {
		var err error
		producer, err = kgo.NewClient(append(kafka.ProducerOpts(), kgo.SeedBrokers(cfg.brokers...))...)
		if err != nil {
			return fmt.Errorf("kafka client: %w", err)
		}
		defer producer.Close()
		if err := kafka.WaitReady(ctx, producer); err != nil {
			return err
		}
		if err := kafka.EnsureTopics(ctx, producer, int32(cfg.partitions)); err != nil {
			return err
		}
		acks = kafka.NewAckTracker()
		position = acks.SafeID
		logger.Info("publishing to kafka", "brokers", cfg.brokers, "topic", kafka.TopicEdits)
	}

	metrics.Serve(ctx, cfg.metricsAddr, logger)
	metrics.CounterFunc("wikipulse_ingest_connects_total", "Connections made to Wikimedia (they close ours every 15 min).",
		func() float64 { return float64(client.Connects()) })
	if acks != nil {
		metrics.GaugeFunc("wikipulse_ingest_unacked_records", "Events sent to Kafka but not acked yet.",
			func() float64 { return float64(acks.InFlight()) })
	}

	var st stats
	go reportStats(ctx, logger, &st, client, cfg.statsEvery)
	if cfg.checkpointPath != "" {
		go saveCheckpoints(ctx, logger, cfg.checkpointPath, position)
	}

	logger.Info("starting ingester", "user_agent", client.UserAgent, "print_wikis", keys(cfg.wikis))
	start := time.Now()
	pastUntil := 0 // article edits in a row at or after cfg.until
	err := client.Run(ctx, func(ev sse.Event) error {
		st.events.Add(1)
		metrics.IngestEvents.Inc()
		if ev.Type != "message" {
			logger.Warn("non-message event", "type", ev.Type, "data", ev.Data)
			return nil
		}
		if rec != nil {
			if cfg.recordArticles || !cfg.until.IsZero() {
				rc, err := wiki.Parse([]byte(ev.Data))
				if err != nil || rc.IsCanary() {
					return nil
				}
				if !cfg.until.IsZero() && rc.IsArticleEdit() {
					if rc.Meta.DT.Before(cfg.until) {
						pastUntil = 0
					} else {
						// A late timestamp isn't the end. History comes back as one stream
						// per data centre, and the quiet one can race days ahead of the
						// busy one. Only a long unbroken run means both are past the end.
						if pastUntil++; pastUntil >= 20_000 {
							return errDone
						}
						return nil
					}
				}
				if cfg.recordArticles && (!rc.IsArticleEdit() || (len(cfg.wikis) > 0 && !cfg.wikis[rc.Wiki])) {
					return nil
				}
			}
			if err := rec.Write(recorder.Record{ID: ev.ID, Event: ev.Type, Data: []byte(ev.Data)}); err != nil {
				return fmt.Errorf("record: %w", err)
			}
			if n := st.recorded.Add(1); cfg.recordMax > 0 && n >= int64(cfg.recordMax) {
				return errDone
			}
		}
		rc, err := wiki.Parse([]byte(ev.Data))
		if err != nil {
			st.badJSON.Add(1)
			metrics.IngestMalformed.Inc()
			logger.Debug("skipping malformed event", "err", err)
			return nil
		}
		if rc.IsCanary() {
			st.canaries.Add(1)
			return nil
		}
		metrics.IngestDelay.Observe(time.Since(rc.Meta.DT).Seconds())
		if producer != nil {
			select {
			case err := <-produceErr:
				return fmt.Errorf("kafka produce failed: %w", err)
			default:
			}
			seq := acks.Track(ev.ID)
			// WithoutCancel: on Ctrl+C, records already handed over still get delivered by Flush.
			producer.Produce(context.WithoutCancel(ctx), &kgo.Record{
				Topic: kafka.TopicEdits,
				Key:   []byte(rc.Wiki + ":" + rc.Title),
				Value: []byte(ev.Data),
				// No Timestamp: franz-go measures its delivery timeout from the record
				// timestamp, so an old event time would make the record expire at once.
				// The event time is inside the JSON (meta.dt) anyway.
				Headers: []kgo.RecordHeader{{Key: "sse-id", Value: []byte(ev.ID)}},
			}, func(_ *kgo.Record, err error) {
				if err != nil {
					// franz-go already retried; stop so the checkpoint never skips this event.
					if ctx.Err() == nil {
						select {
						case produceErr <- err:
						default:
						}
					}
					return
				}
				acks.Ack(seq)
				st.published.Add(1)
				metrics.IngestPublished.Inc()
			})
		}
		if !rc.IsArticleEdit() {
			return nil
		}
		st.articleEdits.Add(1)
		if !cfg.quiet && (len(cfg.wikis) == 0 || cfg.wikis[rc.Wiki]) {
			printEdit(rc)
		}
		return nil
	})

	if producer != nil {
		// Give in-flight records a chance to land so the final checkpoint is as fresh as possible.
		fctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		if ferr := producer.Flush(fctx); ferr != nil {
			logger.Warn("flush kafka", "err", ferr, "in_flight", acks.InFlight())
		}
		cancel()
	}
	if cfg.checkpointPath != "" {
		if serr := checkpoint.Save(cfg.checkpointPath, position()); serr != nil {
			logger.Error("save checkpoint", "err", serr)
		}
	}
	if rec != nil {
		if cerr := rec.Close(); cerr != nil {
			return fmt.Errorf("close recording: %w", cerr)
		}
		logger.Info("recording saved", "path", cfg.recordPath, "events", rec.Count())
	}
	elapsed := time.Since(start)
	logger.Info("summary",
		"elapsed", elapsed.Round(time.Second),
		"events", st.events.Load(),
		"article_edits", st.articleEdits.Load(),
		"canaries_dropped", st.canaries.Load(),
		"published", st.published.Load(),
		"malformed", st.badJSON.Load(),
		"connections", client.Connects(),
		"avg_events_per_sec", fmt.Sprintf("%.1f", float64(st.events.Load())/elapsed.Seconds()))

	if errors.Is(err, errDone) || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return nil
	}
	return err
}

func printEdit(rc wiki.RecentChange) {
	who := rc.User
	if rc.Bot {
		who += " [bot]"
	}
	kind := "edit"
	if rc.Type == "new" {
		kind = "NEW "
	}
	fmt.Printf("%s  %-8s %s %+6d  %-40.40s  %s\n",
		rc.Meta.DT.Local().Format("15:04:05"), rc.Wiki, kind, rc.SizeDelta(), rc.Title, who)
}

func reportStats(ctx context.Context, logger *slog.Logger, st *stats, c *sse.Client, every time.Duration) {
	t := time.NewTicker(every)
	defer t.Stop()
	var lastEvents, lastArticles int64
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			ev, ar := st.events.Load(), st.articleEdits.Load()
			logger.Info("throughput",
				"events_per_sec", fmt.Sprintf("%.1f", float64(ev-lastEvents)/every.Seconds()),
				"article_edits_per_sec", fmt.Sprintf("%.1f", float64(ar-lastArticles)/every.Seconds()),
				"total_events", ev, "published", st.published.Load(), "recorded", st.recorded.Load(), "connections", c.Connects())
			lastEvents, lastArticles = ev, ar
		}
	}
}

func saveCheckpoints(ctx context.Context, logger *slog.Logger, path string, position func() string) {
	t := time.NewTicker(5 * time.Second)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if err := checkpoint.Save(path, position()); err != nil {
				logger.Warn("save checkpoint", "err", err)
			}
		}
	}
}

func env(key, def string) string {
	if v, ok := os.LookupEnv(key); ok {
		return v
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

func envDur(k string, def time.Duration) time.Duration {
	if d, err := time.ParseDuration(os.Getenv(k)); err == nil {
		return d
	}
	return def
}
