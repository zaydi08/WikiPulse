// Command api serves the WikiPulse REST API, the live SSE stream and the website.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"runtime"
	"strings"
	"syscall"
	"time"

	"github.com/zaydi08/WikiPulse/internal/api"
	"github.com/zaydi08/WikiPulse/internal/kafka"
	"github.com/zaydi08/WikiPulse/internal/live"
	"github.com/zaydi08/WikiPulse/internal/metrics"
	"github.com/zaydi08/WikiPulse/internal/store"
)

func main() {
	addr := flag.String("addr", env("API_ADDR", ":8080"), "listen address")
	brokers := flag.String("brokers", env("WIKIPULSE_BROKERS", "localhost:19092"), "Kafka/Redpanda brokers")
	pgURL := flag.String("pg", env("DATABASE_URL", "postgres://wikipulse:wikipulse@localhost:5432/wikipulse?sslmode=disable"), "Postgres URL")
	redisAddr := flag.String("redis", env("REDIS_ADDR", "localhost:6379"), "Redis address")
	webDir := flag.String("web", env("WEB_DIR", "web/dist"), "built website directory (empty = API only)")
	wikis := flag.String("wikis", env("API_LIVE_WIKIS", "enwiki"), "wikis whose edits go to the live pulse")
	contact := flag.String("contact", env("WIKIPULSE_CONTACT", "https://github.com/zaydi08/WikiPulse"), "contact for the User-Agent")
	burst := flag.Float64("rate-burst", 60, "rate limit: burst size per client")
	rate := flag.Float64("rate-per-sec", 10, "rate limit: refill per second")
	metricsAddr := flag.String("metrics", env("METRICS_ADDR", ""), "serve Prometheus metrics here, e.g. :9100 (empty = off)")
	flag.Parse()

	var level slog.Level
	_ = level.UnmarshalText([]byte(env("LOG_LEVEL", "info")))
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: level}))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	db, err := store.Open(ctx, *pgURL)
	if err != nil {
		logger.Error("postgres", "err", err)
		os.Exit(1)
	}
	defer db.Close()
	if _, err := db.Migrate(ctx); err != nil {
		logger.Error("migrate", "err", err)
		os.Exit(1)
	}
	rd := live.New(*redisAddr).R
	defer rd.Close()

	if *webDir != "" {
		if _, err := os.Stat(*webDir + "/index.html"); err != nil {
			logger.Warn("website not built; serving API only (run `make web`)", "dir", *webDir)
			*webDir = ""
		}
	}

	hub := api.NewHub(256)
	metrics.Serve(ctx, *metricsAddr, logger)
	metrics.GaugeFunc("wikipulse_sse_clients", "Browsers connected to the live stream.", func() float64 { return float64(hub.Clients()) })
	metrics.CounterFunc("wikipulse_sse_sent_total", "Live messages queued to browsers.", func() float64 { return float64(hub.Sent()) })
	metrics.CounterFunc("wikipulse_sse_dropped_total", "Live messages skipped because a browser was too slow.", func() float64 { return float64(hub.Dropped()) })
	wikiSet := map[string]bool{}
	for _, w := range strings.Split(*wikis, ",") {
		if w = strings.TrimSpace(w); w != "" {
			wikiSet[w] = true
		}
	}
	feed := &api.Feed{Brokers: kafka.Brokers(*brokers), Wikis: wikiSet, Hub: hub, Logger: logger}
	go func() {
		if err := feed.Run(ctx); err != nil && !errors.Is(err, context.Canceled) {
			logger.Error("live feed stopped", "err", err)
		}
	}()

	srv := &api.Server{
		DB: db, Redis: rd, Hub: hub, Logger: logger, WebDir: *webDir,
		Limiter: &api.Limiter{R: rd, Capacity: *burst, Rate: *rate},
		Pageviews: &api.Pageviews{
			HTTP: &http.Client{Timeout: 5 * time.Second}, Redis: rd,
			UserAgent: fmt.Sprintf("WikiPulse-bot/0.4.0 (%s) Go-net-http/%s", *contact, strings.TrimPrefix(runtime.Version(), "go")),
		},
	}
	hs := &http.Server{
		Addr:              *addr,
		Handler:           srv.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
		// No WriteTimeout: the SSE stream is a response that never ends.
		IdleTimeout: 2 * time.Minute,
	}
	go func() {
		<-ctx.Done()
		sctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		hs.Shutdown(sctx)
	}()
	logger.Info("api listening", "addr", *addr, "website", *webDir != "")
	if err := hs.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		logger.Error("http server", "err", err)
		os.Exit(1)
	}
}

func env(k, def string) string {
	if v, ok := os.LookupEnv(k); ok {
		return v
	}
	return def
}
