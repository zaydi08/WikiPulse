package sse

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"
)

func quietLogger() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

func fastBackoff() Backoff {
	return Backoff{Base: time.Millisecond, Max: 5 * time.Millisecond}
}

// A fake EventStreams server that drops the connection after every 2 events and
// resumes from the Last-Event-ID header, like the real one does.
func TestClientReconnectsAndResumes(t *testing.T) {
	const total = 6
	var (
		mu         sync.Mutex
		resumeHdrs []string
		userAgents []string
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		resumeHdrs = append(resumeHdrs, r.Header.Get("Last-Event-ID"))
		userAgents = append(userAgents, r.Header.Get("User-Agent"))
		mu.Unlock()

		start := 0
		if id := r.Header.Get("Last-Event-ID"); id != "" {
			fmt.Sscanf(id, "%d", &start)
		}
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, ":ok\n\n")
		for i := start + 1; i <= total && i <= start+2; i++ {
			fmt.Fprintf(w, "event: message\nid: %d\ndata: {\"n\":%d}\n\n", i, i)
		}
		// returning closes the connection mid-stream
	}))
	defer srv.Close()

	c := &Client{URL: srv.URL, UserAgent: "WikiPulse-test/1.0 (test)", Logger: quietLogger(), Backoff: fastBackoff()}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	var got []string
	err := c.Run(ctx, func(ev Event) error {
		got = append(got, ev.ID)
		if len(got) == total {
			cancel()
		}
		return nil
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Run returned %v", err)
	}
	want := []string{"1", "2", "3", "4", "5", "6"}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("events = %v, want %v (no gaps, no duplicates)", got, want)
	}
	mu.Lock()
	defer mu.Unlock()
	if fmt.Sprint(resumeHdrs[:3]) != fmt.Sprint([]string{"", "2", "4"}) {
		t.Errorf("Last-Event-ID headers = %q", resumeHdrs)
	}
	for _, ua := range userAgents {
		if ua != "WikiPulse-test/1.0 (test)" {
			t.Errorf("User-Agent = %q", ua)
		}
	}
	if c.Connects() < 3 {
		t.Errorf("connects = %d, want >= 3", c.Connects())
	}
}

func TestClientStartsFromCheckpoint(t *testing.T) {
	got := make(chan string, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got <- r.Header.Get("Last-Event-ID")
		fmt.Fprint(w, "data: x\n\n")
	}))
	defer srv.Close()
	c := &Client{URL: srv.URL, Logger: quietLogger(), Backoff: fastBackoff()}
	c.SetLastEventID(`[{"topic":"t","partition":0,"timestamp":1}]`)
	ctx, cancel := context.WithCancel(context.Background())
	_ = c.Run(ctx, func(Event) error { cancel(); return nil })
	if id := <-got; id != `[{"topic":"t","partition":0,"timestamp":1}]` {
		t.Errorf("first request Last-Event-ID = %q", id)
	}
}

func TestClientFatalOn403(t *testing.T) {
	var calls int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		http.Error(w, "please set a User-Agent", http.StatusForbidden)
	}))
	defer srv.Close()
	c := &Client{URL: srv.URL, Logger: quietLogger(), Backoff: fastBackoff()}
	err := c.Run(context.Background(), func(Event) error { return nil })
	var fatal *FatalError
	if !errors.As(err, &fatal) {
		t.Fatalf("want FatalError, got %v", err)
	}
	if calls != 1 {
		t.Errorf("retried a 403 %d times; should give up immediately", calls)
	}
}

func TestClientRetries5xx(t *testing.T) {
	var mu sync.Mutex
	calls := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		calls++
		n := calls
		mu.Unlock()
		if n < 3 {
			http.Error(w, "unavailable", http.StatusServiceUnavailable)
			return
		}
		fmt.Fprint(w, "data: ok\n\n")
	}))
	defer srv.Close()
	c := &Client{URL: srv.URL, Logger: quietLogger(), Backoff: fastBackoff()}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var data string
	_ = c.Run(ctx, func(ev Event) error { data = ev.Data; cancel(); return nil })
	if data != "ok" {
		t.Fatalf("never received the event after 503s (calls=%d)", calls)
	}
}

func TestClientIdleTimeoutReconnects(t *testing.T) {
	var mu sync.Mutex
	calls := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		calls++
		n := calls
		mu.Unlock()
		w.Header().Set("Content-Type", "text/event-stream")
		w.(http.Flusher).Flush()
		if n == 1 {
			<-r.Context().Done() // hang silently: a "zombie" connection
			return
		}
		fmt.Fprint(w, "data: alive\n\n")
	}))
	defer srv.Close()
	c := &Client{URL: srv.URL, Logger: quietLogger(), Backoff: fastBackoff(), IdleTimeout: 100 * time.Millisecond}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var data string
	_ = c.Run(ctx, func(ev Event) error { data = ev.Data; cancel(); return nil })
	if data != "alive" {
		t.Fatal("client did not reconnect after the stream went silent")
	}
}

func TestClientHandlerErrorStops(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, "data: a\n\ndata: b\n\n")
	}))
	defer srv.Close()
	boom := errors.New("boom")
	c := &Client{URL: srv.URL, Logger: quietLogger(), Backoff: fastBackoff()}
	if err := c.Run(context.Background(), func(Event) error { return boom }); !errors.Is(err, boom) {
		t.Fatalf("Run = %v, want boom", err)
	}
}
