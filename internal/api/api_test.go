package api

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

func TestHubDropsForSlowClientOnly(t *testing.T) {
	h := NewHub(2)
	fast, leaveFast := h.Subscribe()
	defer leaveFast()
	_, leaveSlow := h.Subscribe() // never reads
	defer leaveSlow()

	got := 0
	for i := 0; i < 10; i++ {
		h.Broadcast(Message{Event: "edit", Data: []byte(fmt.Sprint(i))})
		select { // the fast client keeps up
		case <-fast:
			got++
		default:
		}
	}
	if got != 10 {
		t.Errorf("fast client got %d/10 messages; a slow client must not affect it", got)
	}
	if h.Dropped() != 8 { // slow client: 2 buffered, 8 dropped
		t.Errorf("dropped = %d, want 8", h.Dropped())
	}
	leaveSlow()
	if h.Clients() != 1 {
		t.Errorf("clients = %d after leave", h.Clients())
	}
}

func TestProjectMapping(t *testing.T) {
	for wiki, want := range map[string]string{"enwiki": "en.wikipedia", "dewiki": "de.wikipedia", "commonswiki": "", "wikidatawiki": "", "enwiktionary": ""} {
		got, ok := project(wiki)
		if got != want || ok != (want != "") {
			t.Errorf("project(%q) = %q, %v", wiki, got, ok)
		}
	}
}

func testRedis(t *testing.T) *redis.Client {
	addr := os.Getenv("WIKIPULSE_TEST_REDIS")
	if addr == "" {
		t.Skip("WIKIPULSE_TEST_REDIS not set; skipping Redis integration test")
	}
	r := redis.NewClient(&redis.Options{Addr: addr, DB: 14})
	r.FlushDB(context.Background())
	t.Cleanup(func() { r.Close() })
	return r
}

func TestTokenBucket(t *testing.T) {
	r := testRedis(t)
	now := time.Unix(1_800_000_000, 0)
	l := &Limiter{R: r, Capacity: 5, Rate: 1, Now: func() time.Time { return now }}
	ctx := context.Background()

	for i := 0; i < 5; i++ {
		if d, _ := l.Allow(ctx, "1.2.3.4"); !d.Allowed {
			t.Fatalf("request %d of the burst was rejected", i+1)
		}
	}
	d, _ := l.Allow(ctx, "1.2.3.4")
	if d.Allowed || d.RetryAfter <= 0 {
		t.Fatalf("6th request in the same instant: %+v, want rejected with a retry delay", d)
	}
	if d2, _ := l.Allow(ctx, "5.6.7.8"); !d2.Allowed {
		t.Error("another client was limited by the first client's bucket")
	}
	now = now.Add(2 * time.Second) // refill 2 tokens
	for i := 0; i < 2; i++ {
		if d, _ := l.Allow(ctx, "1.2.3.4"); !d.Allowed {
			t.Fatalf("refilled token %d rejected", i+1)
		}
	}
	if d, _ := l.Allow(ctx, "1.2.3.4"); d.Allowed {
		t.Error("allowed more than the refill")
	}
}

func TestRateLimitMiddlewareReturns429(t *testing.T) {
	r := testRedis(t)
	s := &Server{Limiter: &Limiter{R: r, Capacity: 2, Rate: 0.001}, Logger: quietLogger()}
	h := s.rateLimit(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.Write([]byte("ok")) }))
	codes := []int{}
	for i := 0; i < 3; i++ {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest("GET", "/api/v1/stats", nil)
		req.RemoteAddr = "9.9.9.9:1234"
		h.ServeHTTP(rec, req)
		codes = append(codes, rec.Code)
		if i == 2 && rec.Header().Get("Retry-After") == "" {
			t.Error("429 without Retry-After")
		}
	}
	if fmt.Sprint(codes) != "[200 200 429]" {
		t.Errorf("codes = %v", codes)
	}
}

func TestPageviewsParsesAndCaches(t *testing.T) {
	r := testRedis(t)
	calls := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		calls++
		if !strings.Contains(req.URL.Path, "/per-article/en.wikipedia/all-access/user/The_Voice/daily/") {
			t.Errorf("unexpected path %s", req.URL.Path)
		}
		if !strings.HasPrefix(req.Header.Get("User-Agent"), "WikiPulse") {
			t.Errorf("missing descriptive User-Agent")
		}
		fmt.Fprint(w, `{"items":[{"timestamp":"2026121400","views":4259}]}`)
	}))
	defer srv.Close()
	p := &Pageviews{HTTP: srv.Client(), Redis: r, UserAgent: "WikiPulse-test", BaseURL: srv.URL}
	for i := 0; i < 2; i++ {
		got, err := p.Daily(context.Background(), "enwiki", "The Voice")
		if err != nil || len(got) != 1 || got[0].Date != "2026-12-14" || got[0].Views != 4259 {
			t.Fatalf("Daily = %+v, %v", got, err)
		}
	}
	if calls != 1 {
		t.Errorf("upstream called %d times; second call should hit the Redis cache", calls)
	}
}
