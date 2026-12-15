// Package api serves the REST API, the live event stream and the website.
package api

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/zaydi08/WikiPulse/internal/live"
	"github.com/zaydi08/WikiPulse/internal/metrics"
	"github.com/zaydi08/WikiPulse/internal/store"
)

//go:embed openapi.yaml
var openapiSpec []byte

// Server holds the API's dependencies.
type Server struct {
	DB        *store.DB
	Redis     *redis.Client
	Hub       *Hub
	Limiter   *Limiter
	Pageviews *Pageviews
	WebDir    string // built website (web/dist); empty = API only
	Logger    *slog.Logger
	// TrustProxy uses X-Forwarded-For for the client IP (only behind a trusted proxy).
	TrustProxy bool
}

// Handler builds the router (Go 1.22+ method/path patterns; no framework needed).
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.Write([]byte("ok")) })
	mux.HandleFunc("GET /readyz", s.ready)
	mux.HandleFunc("GET /api/openapi.yaml", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/yaml")
		w.Write(openapiSpec)
	})
	mux.HandleFunc("GET /api/docs", docsPage)

	api := http.NewServeMux()
	api.HandleFunc("GET /api/v1/trending", timed("trending", s.trending))
	api.HandleFunc("GET /api/v1/detections", timed("detections", s.detections))
	api.HandleFunc("GET /api/v1/article", timed("article", s.article))
	api.HandleFunc("GET /api/v1/stats", timed("stats", s.stats))
	api.HandleFunc("GET /api/v1/stream", s.stream)
	mux.Handle("/api/v1/", s.rateLimit(api))

	if s.WebDir != "" {
		mux.Handle("/", spa(s.WebDir))
	}
	return s.logRequests(mux)
}

func (s *Server) ready(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	if err := s.DB.Pool.Ping(ctx); err != nil {
		http.Error(w, "postgres: "+err.Error(), http.StatusServiceUnavailable)
		return
	}
	if err := s.Redis.Ping(ctx).Err(); err != nil {
		http.Error(w, "redis: "+err.Error(), http.StatusServiceUnavailable)
		return
	}
	w.Write([]byte("ready"))
}

// --- REST handlers ---------------------------------------------------------

// GET /api/v1/trending?wiki=enwiki&limit=25
func (s *Server) trending(w http.ResponseWriter, r *http.Request) {
	wiki := query(r, "wiki", "enwiki")
	limit := clamp(intQuery(r, "limit", 25), 1, 100)
	raw, err := s.Redis.Get(r.Context(), "trending:snapshot").Bytes()
	if errors.Is(err, redis.Nil) {
		writeJSON(w, http.StatusOK, map[string]any{"as_of": nil, "articles": []any{}, "note": "warming up: no snapshot yet"})
		return
	}
	if err != nil {
		s.fail(w, err)
		return
	}
	var snap live.Snapshot
	if err := json.Unmarshal(raw, &snap); err != nil {
		s.fail(w, err)
		return
	}
	arts := snap.Articles[:0:0]
	for _, a := range snap.Articles {
		if a.Wiki == wiki {
			arts = append(arts, a)
		}
	}
	if len(arts) > limit {
		arts = arts[:limit]
	}
	snap.Articles = arts
	writeJSON(w, http.StatusOK, snap)
}

// GET /api/v1/detections?kind=spike&limit=50&before=RFC3339
func (s *Server) detections(w http.ResponseWriter, r *http.Request) {
	kind := query(r, "kind", "")
	if kind != "" && kind != "spike" && kind != "edit_war" && kind != "vandalism" {
		writeError(w, http.StatusBadRequest, "kind must be spike, edit_war or vandalism")
		return
	}
	var before time.Time
	if b := r.URL.Query().Get("before"); b != "" {
		t, err := time.Parse(time.RFC3339Nano, b)
		if err != nil {
			writeError(w, http.StatusBadRequest, "before must be an RFC 3339 timestamp")
			return
		}
		before = t
	}
	ds, err := s.DB.RecentDetections(r.Context(), kind, before, clamp(intQuery(r, "limit", 50), 1, 200))
	if err != nil {
		s.fail(w, err)
		return
	}
	resp := map[string]any{"detections": ds}
	if len(ds) > 0 {
		resp["next_before"] = ds[len(ds)-1].LastAt.Format(time.RFC3339Nano)
	}
	writeJSON(w, http.StatusOK, resp)
}

// GET /api/v1/article?wiki=enwiki&title=...&hours=24
// Titles can contain "/", so they go in the query string, not the path.
func (s *Server) article(w http.ResponseWriter, r *http.Request) {
	wiki, title := query(r, "wiki", "enwiki"), r.URL.Query().Get("title")
	if title == "" {
		writeError(w, http.StatusBadRequest, "title is required")
		return
	}
	hours := clamp(intQuery(r, "hours", 24), 1, 168)
	ctx := r.Context()
	hist, err := s.DB.ArticleHistory(ctx, wiki, title, time.Duration(hours)*time.Hour)
	if err != nil {
		s.fail(w, err)
		return
	}
	dets, err := s.DB.ArticleDetections(ctx, wiki, title, 20)
	if err != nil {
		s.fail(w, err)
		return
	}
	recent, err := s.DB.ArticleRecentEdits(ctx, wiki, title, 25)
	if err != nil {
		s.fail(w, err)
		return
	}
	resp := map[string]any{"wiki": wiki, "title": title, "hours": hours, "minutes": hist, "detections": dets, "recent_edits": recent}
	if s.Pageviews != nil {
		if pv, err := s.Pageviews.Daily(ctx, wiki, title); err == nil {
			resp["pageviews"] = pv
		} else {
			resp["pageviews_error"] = err.Error() // enrichment is optional; the page still works
		}
	}
	writeJSON(w, http.StatusOK, resp)
}

// GET /api/v1/stats: cached in Redis for 5 s, so a busy dashboard costs the
// database one aggregate query per 5 s, not one per viewer.
func (s *Server) stats(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	if raw, err := s.Redis.Get(ctx, "cache:stats").Bytes(); err == nil {
		w.Header().Set("X-Cache", "HIT")
		writeRaw(w, raw)
		return
	}
	st, err := s.DB.Stats(ctx)
	if err != nil {
		s.fail(w, err)
		return
	}
	out := map[string]any{"stats": st, "live_clients": s.Hub.Clients(), "generated_at": time.Now().UTC()}
	raw, _ := json.Marshal(out)
	s.Redis.Set(ctx, "cache:stats", raw, 5*time.Second)
	w.Header().Set("X-Cache", "MISS")
	writeRaw(w, raw)
}

// GET /api/v1/stream: Server-Sent Events. Browsers reconnect on their own.
func (s *Server) stream(w http.ResponseWriter, r *http.Request) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		writeError(w, http.StatusInternalServerError, "streaming unsupported")
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("X-Accel-Buffering", "no") // tell proxies like nginx not to buffer
	ch, leave := s.Hub.Subscribe()
	defer leave()

	// Send the current trending list immediately so the page isn't empty.
	if raw, err := s.Redis.Get(r.Context(), "trending:snapshot").Bytes(); err == nil {
		fmt.Fprintf(w, "event: trending\ndata: %s\n\n", raw)
	}
	fmt.Fprint(w, "retry: 3000\n\n")
	flusher.Flush()

	heartbeat := time.NewTicker(15 * time.Second)
	defer heartbeat.Stop()
	for {
		select {
		case <-r.Context().Done():
			return
		case <-heartbeat.C:
			fmt.Fprint(w, ": ping\n\n") // comment line keeps idle proxies from closing us
			flusher.Flush()
		case m := <-ch:
			fmt.Fprintf(w, "event: %s\ndata: %s\n\n", m.Event, m.Data)
			// Drain whatever else is queued before flushing: fewer syscalls under load.
		drain:
			for n := 0; n < 64; n++ {
				select {
				case m = <-ch:
					fmt.Fprintf(w, "event: %s\ndata: %s\n\n", m.Event, m.Data)
				default:
					break drain
				}
			}
			flusher.Flush()
		}
	}
}

// --- middleware -------------------------------------------------------------

func (s *Server) rateLimit(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if s.Limiter == nil || r.URL.Path == "/api/v1/stream" { // SSE is one long request
			next.ServeHTTP(w, r)
			return
		}
		d, err := s.Limiter.Allow(r.Context(), s.clientIP(r))
		if err != nil {
			s.Logger.Warn("rate limiter unavailable, allowing request", "err", err)
		}
		w.Header().Set("X-RateLimit-Limit", strconv.Itoa(int(s.Limiter.Capacity)))
		w.Header().Set("X-RateLimit-Remaining", strconv.Itoa(d.Remaining))
		if !d.Allowed {
			metrics.RateLimited.Inc()
			w.Header().Set("Retry-After", strconv.Itoa(int(d.RetryAfter.Seconds())+1))
			writeError(w, http.StatusTooManyRequests, "rate limit exceeded")
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (s *Server) clientIP(r *http.Request) string {
	if s.TrustProxy {
		if xff := r.Header.Get("X-Forwarded-For"); xff != "" {
			return strings.TrimSpace(strings.Split(xff, ",")[0])
		}
	}
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return r.RemoteAddr
	}
	return host
}

// timed records a route's latency. The label is a fixed route name, never the raw
// URL: one time series per article title would overwhelm Prometheus.
func timed(route string, h http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rec := &statusRecorder{ResponseWriter: w, status: 200}
		h(rec, r)
		metrics.HTTPSeconds.WithLabelValues(route, strconv.Itoa(rec.status)).Observe(time.Since(start).Seconds())
	}
}

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (s *statusRecorder) WriteHeader(code int) { s.status = code; s.ResponseWriter.WriteHeader(code) }
func (s *statusRecorder) Flush() {
	if f, ok := s.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

func (s *Server) logRequests(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rec := &statusRecorder{ResponseWriter: w, status: 200}
		next.ServeHTTP(rec, r)
		if strings.HasPrefix(r.URL.Path, "/api/") {
			s.Logger.Debug("request", "method", r.Method, "path", r.URL.Path, "status", rec.status, "took", time.Since(start))
		}
	})
}

// spa serves the built website; unknown paths fall back to index.html so the
// front-end router can handle URLs like /article?title=... on reload.
func spa(dir string) http.Handler {
	fs := http.FileServer(http.Dir(dir))
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p := filepath.Join(dir, filepath.Clean("/"+r.URL.Path))
		if st, err := os.Stat(p); err != nil || st.IsDir() {
			if r.URL.Path != "/" {
				http.ServeFile(w, r, filepath.Join(dir, "index.html"))
				return
			}
		}
		if strings.HasPrefix(r.URL.Path, "/assets/") {
			w.Header().Set("Cache-Control", "public, max-age=31536000, immutable") // hashed filenames
		}
		fs.ServeHTTP(w, r)
	})
}

func docsPage(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	fmt.Fprint(w, `<!doctype html><html><head><title>WikiPulse API</title>
<link rel="stylesheet" href="https://unpkg.com/swagger-ui-dist@5/swagger-ui.css"></head>
<body><div id="ui"></div><script src="https://unpkg.com/swagger-ui-dist@5/swagger-ui-bundle.js"></script>
<script>SwaggerUIBundle({url:'/api/openapi.yaml',dom_id:'#ui'})</script></body></html>`)
}

// --- helpers ----------------------------------------------------------------

func (s *Server) fail(w http.ResponseWriter, err error) {
	if errors.Is(err, context.Canceled) {
		return
	}
	s.Logger.Error("request failed", "err", err)
	writeError(w, http.StatusInternalServerError, "internal error")
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(v)
}

func writeRaw(w http.ResponseWriter, raw []byte) {
	w.Header().Set("Content-Type", "application/json")
	w.Write(raw)
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}

func query(r *http.Request, k, def string) string {
	if v := r.URL.Query().Get(k); v != "" {
		return v
	}
	return def
}

func intQuery(r *http.Request, k string, def int) int {
	if n, err := strconv.Atoi(r.URL.Query().Get(k)); err == nil {
		return n
	}
	return def
}

func clamp(v, lo, hi int) int { return max(lo, min(hi, v)) }
