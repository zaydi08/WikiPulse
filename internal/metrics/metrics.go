// Package metrics exposes Prometheus metrics (and Go's pprof profiler) for every
// service on a small side HTTP server, separate from user traffic.
//
// Naming follows the Prometheus conventions: base units (seconds), counters end
// in _total, and labels only where the set of values is small and fixed. An
// article title must never be a label: every distinct value is a new time series.
package metrics

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/http/pprof"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// latency buckets from 5 ms to ~2.7 min: wide enough for "event happened at
// Wikimedia -> row committed here", which includes the network and batching.
var pipelineBuckets = prometheus.ExponentialBuckets(0.005, 2, 16)

var (
	// Ingester
	IngestEvents    = counter("wikipulse_ingest_events_total", "Events received from Wikimedia (including canaries and malformed).")
	IngestPublished = counter("wikipulse_ingest_published_total", "Events durably acked by Kafka.")
	IngestMalformed = counter("wikipulse_ingest_malformed_total", "Events whose JSON could not be decoded.")
	IngestDelay     = histogram("wikipulse_ingest_delay_seconds", "Time from the edit happening to us receiving it.", pipelineBuckets)

	// Kafka consumers (processor, store)
	ConsumedRecords = counterVec("wikipulse_consumed_records_total", "Kafka records consumed.", "service")
	ConsumerLag     = gaugeVec("wikipulse_consumer_lag_records", "Records written to Kafka but not yet processed, per partition.", "service", "topic", "partition")

	// Processor
	Alerts          = counterVec("wikipulse_alerts_opened_total", "Incidents opened, by kind.", "kind")
	DetectDelay     = histogram("wikipulse_detect_delay_seconds", "Time from the edit that triggered an alert to the alert being published.", pipelineBuckets)
	ArticlesTracked = gauge("wikipulse_articles_tracked", "Articles currently held in detector memory.")

	// Store
	RowsInserted = counter("wikipulse_store_rows_inserted_total", "New rows written to Postgres.")
	BatchRows    = histogram("wikipulse_store_batch_rows", "Rows per database transaction.", prometheus.ExponentialBuckets(1, 2, 15))
	WriteSeconds = histogram("wikipulse_store_write_seconds", "Duration of one batch write (edits + alerts + trending).", prometheus.ExponentialBuckets(0.001, 2, 14))
	StoreDelay   = histogram("wikipulse_store_delay_seconds", "Time from the edit happening to its row being committed.", pipelineBuckets)

	// API
	HTTPSeconds = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name: "wikipulse_http_request_seconds", Help: "API request duration by route and status.",
		Buckets: []float64{.0005, .001, .0025, .005, .01, .025, .05, .1, .25, .5, 1, 2.5},
	}, []string{"route", "status"})
	RateLimited = counter("wikipulse_http_rate_limited_total", "Requests rejected with 429.")
)

// Serve runs the metrics server until ctx ends. An empty addr disables it.
// Metrics must never take a service down, so failures are logged, not returned.
func Serve(ctx context.Context, addr string, logger *slog.Logger) {
	if addr == "" {
		return
	}
	srv := &http.Server{Addr: addr, Handler: Handler(), ReadHeaderTimeout: 5 * time.Second}
	go func() {
		<-ctx.Done()
		srv.Close()
	}()
	go func() {
		logger.Info("metrics listening", "addr", addr)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("metrics server", "err", err)
		}
	}()
}

// Handler serves /metrics and /debug/pprof/.
func Handler() http.Handler {
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", promhttp.Handler())
	mux.HandleFunc("GET /debug/pprof/", pprof.Index)
	mux.HandleFunc("GET /debug/pprof/profile", pprof.Profile)
	mux.HandleFunc("GET /debug/pprof/trace", pprof.Trace)
	return mux
}

// GaugeFunc registers a gauge whose value is read at scrape time.
func GaugeFunc(name, help string, f func() float64) {
	promauto.NewGaugeFunc(prometheus.GaugeOpts{Name: name, Help: help}, f)
}

// CounterFunc registers a counter whose value is read at scrape time.
func CounterFunc(name, help string, f func() float64) {
	promauto.NewCounterFunc(prometheus.CounterOpts{Name: name, Help: help}, f)
}

func counter(name, help string) prometheus.Counter {
	return promauto.NewCounter(prometheus.CounterOpts{Name: name, Help: help})
}
func counterVec(name, help string, labels ...string) *prometheus.CounterVec {
	return promauto.NewCounterVec(prometheus.CounterOpts{Name: name, Help: help}, labels)
}
func gauge(name, help string) prometheus.Gauge {
	return promauto.NewGauge(prometheus.GaugeOpts{Name: name, Help: help})
}
func gaugeVec(name, help string, labels ...string) *prometheus.GaugeVec {
	return promauto.NewGaugeVec(prometheus.GaugeOpts{Name: name, Help: help}, labels)
}
func histogram(name, help string, buckets []float64) prometheus.Histogram {
	return promauto.NewHistogram(prometheus.HistogramOpts{Name: name, Help: help, Buckets: buckets})
}
