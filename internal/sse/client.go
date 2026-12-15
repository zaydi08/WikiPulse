package sse

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"sync"
	"time"
)

// FatalError means retrying will not help (bad URL, User-Agent rejected, ...).
type FatalError struct{ Err error }

func (e *FatalError) Error() string { return "fatal: " + e.Err.Error() }
func (e *FatalError) Unwrap() error { return e.Err }

// Client keeps one SSE subscription alive across disconnects.
//
// On every reconnect it sends the Last-Event-ID header so the server resumes
// right after the last event we received, instead of skipping or replaying data.
type Client struct {
	URL         string
	UserAgent   string
	HTTP        *http.Client
	Logger      *slog.Logger
	Backoff     Backoff
	IdleTimeout time.Duration // reconnect if no bytes arrive for this long (0 = never)

	// LastEventID resumes from a checkpoint on the first connect. Updated as events arrive.
	mu          sync.Mutex
	lastEventID string

	// Stats, readable while running.
	connects int
}

// SetLastEventID sets the resume point. Call before Run.
func (c *Client) SetLastEventID(id string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.lastEventID = id
}

// LastEventID is safe to call from other goroutines (e.g. a checkpoint writer).
func (c *Client) LastEventID() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.lastEventID
}

// Connects returns how many successful connections have been made.
func (c *Client) Connects() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.connects
}

// Run streams events into handle until ctx is cancelled, handle returns an
// error, or a FatalError occurs. Transient failures are retried forever with backoff.
func (c *Client) Run(ctx context.Context, handle func(Event) error) error {
	if c.HTTP == nil {
		// No overall timeout: the response body is an endless stream.
		c.HTTP = &http.Client{}
	}
	if c.Logger == nil {
		c.Logger = slog.Default()
	}
	attempt := 0
	for {
		got, serverRetry, err := c.connectOnce(ctx, handle)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		var fatal *FatalError
		if errors.As(err, &fatal) {
			return err
		}
		var herr *handlerError
		if errors.As(err, &herr) {
			return herr.err
		}
		if got > 0 {
			attempt = 0 // the connection was healthy; start backoff over
		}
		delay := c.Backoff.Delay(attempt)
		if serverRetry > delay {
			delay = serverRetry
		}
		attempt++
		c.Logger.Warn("stream disconnected, reconnecting",
			"err", err, "events_this_conn", got, "attempt", attempt, "delay", delay.Round(time.Millisecond))
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(delay):
		}
	}
}

type handlerError struct{ err error }

func (e *handlerError) Error() string { return e.err.Error() }

func (c *Client) connectOnce(ctx context.Context, handle func(Event) error) (events int, retry time.Duration, err error) {
	connCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	req, err := http.NewRequestWithContext(connCtx, http.MethodGet, c.URL, nil)
	if err != nil {
		return 0, 0, &FatalError{err}
	}
	req.Header.Set("Accept", "text/event-stream")
	req.Header.Set("Cache-Control", "no-cache")
	req.Header.Set("User-Agent", c.UserAgent)
	resume := c.LastEventID()
	if resume != "" {
		req.Header.Set("Last-Event-ID", resume)
	}

	resp, err := c.HTTP.Do(req)
	if err != nil {
		return 0, 0, err
	}
	defer resp.Body.Close()

	switch {
	case resp.StatusCode == http.StatusOK:
	case resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500:
		return 0, retryAfter(resp), fmt.Errorf("server returned %s", resp.Status)
	default:
		// 400/403/404...: our request is wrong (often a missing User-Agent). Don't hammer.
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return 0, 0, &FatalError{fmt.Errorf("server returned %s: %s", resp.Status, body)}
	}

	c.mu.Lock()
	c.connects++
	c.mu.Unlock()
	c.Logger.Info("connected to stream", "url", c.URL, "resumed", resume != "")

	var body io.Reader = resp.Body
	if c.IdleTimeout > 0 {
		body = newIdleReader(resp.Body, c.IdleTimeout, cancel)
	}
	p := NewParser(body, resume)
	for {
		ev, perr := p.Next()
		// Record the id even when we don't get a full event, so we never re-read it.
		c.SetLastEventID(p.LastEventID())
		if perr != nil {
			if perr == io.EOF {
				perr = io.ErrUnexpectedEOF // the stream should never end on its own
			}
			if connCtx.Err() != nil && ctx.Err() == nil {
				perr = fmt.Errorf("no data for %s: %w", c.IdleTimeout, perr)
			}
			return events, p.Retry(), perr
		}
		events++
		if herr := handle(ev); herr != nil {
			return events, p.Retry(), &handlerError{herr}
		}
	}
}

func retryAfter(resp *http.Response) time.Duration {
	if s := resp.Header.Get("Retry-After"); s != "" {
		if d, err := time.ParseDuration(s + "s"); err == nil {
			return d
		}
	}
	return 0
}

// idleReader cancels the connection if Read sees no bytes for `timeout`.
// TCP alone can take many minutes to notice a dead peer; this notices in seconds.
type idleReader struct {
	r     io.Reader
	timer *time.Timer
	d     time.Duration
}

func newIdleReader(r io.Reader, d time.Duration, onIdle func()) *idleReader {
	return &idleReader{r: r, d: d, timer: time.AfterFunc(d, onIdle)}
}

func (ir *idleReader) Read(b []byte) (int, error) {
	n, err := ir.r.Read(b)
	if n > 0 {
		ir.timer.Reset(ir.d)
	}
	if err != nil {
		ir.timer.Stop()
	}
	return n, err
}
