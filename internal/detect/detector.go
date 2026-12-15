// Package detect finds "breaking" articles: ones whose human edit rate jumps far
// above that article's own normal rate.
//
// How it works, per article:
//
//  1. Current rate: a sliding window (default 10 min) holding the time and author
//     of each recent human edit.
//  2. Normal rate (baseline): an exponentially decayed count of the edits that
//     have *left* the window. Decay time constant τ (default 6 h) means an edit
//     from 6 h ago counts ~37% as much as one from just now. Edits inside the
//     window are excluded so a burst can't inflate its own baseline.
//  3. Score: a Poisson z-score, z = (k - λ) / sqrt(λ), where k is the window count
//     and λ is the count the baseline predicts for one window. Edit counts are
//     roughly Poisson, whose variance equals its mean, so sqrt(λ) is the expected
//     noise. λ has a floor so articles with no history don't divide by ~0.
//  4. Gates (to kill the common false positives):
//     - at least MinEdits edits in the window,
//     - from at least MinEditors distinct people (one person saving 10 small
//     fixes in a row is the #1 false positive),
//     - no single editor making more than MaxTopShare of the window's edits
//     (a crowd reacting to news looks different from one busy editor plus
//     two passers-by),
//     - bot edits are ignored entirely (bots do mass maintenance runs),
//     - reverts, and the edits they undo, are not counted. A vandal and the three
//     patrollers cleaning up look like a crowd, but nothing has happened in the
//     world. On the Dec 8 development day this pattern caused most false alarms.
//  5. Dedup: once an article alerts, it stays "active" and won't open a new alert
//     until it has been quiet for Cooldown. While active, new peaks update the
//     same alert (same AlertID), so downstream writes are idempotent upserts.
//
// Everything uses *event time* (when the edit happened), never the wall clock,
// so replaying a recording 100x faster gives exactly the same alerts.
package detect

import (
	"crypto/sha1"
	"encoding/hex"
	"fmt"
	"math"
	"sort"
	"time"
)

// Edit is the minimal view of an article edit the detector needs.
type Edit struct {
	EventID string // meta.id (unique per event): used for dedup of replays
	Wiki    string
	Title   string
	User    string
	Bot     bool
	Time    time.Time

	IsRevert     bool   // this edit undoes someone else's
	RevertedUser string // whose edits it undoes, "" if the summary doesn't say
}

// Key identifies an article across wikis.
func (e Edit) Key() string { return e.Wiki + ":" + e.Title }

// Config tunes detection. Zero values fall back to defaults.
type Config struct {
	Window      time.Duration // sliding window for the current rate
	BaselineTau time.Duration // decay time constant of the baseline
	MinLambda   float64       // floor on expected edits per window
	MinEdits    int
	MinEditors  int
	MaxTopShare float64 // max fraction of window edits by the single busiest editor
	ZThreshold  float64
	Cooldown    time.Duration // quiet time before a new alert can open
	IdleEvict   time.Duration // drop state for articles idle this long
	DedupSize   int           // how many recent event IDs to remember
}

// DefaultConfig values are a starting point; Phase 6 tunes them against hand labels.
func DefaultConfig() Config {
	return Config{
		Window:      10 * time.Minute,
		BaselineTau: 6 * time.Hour,
		MinLambda:   0.5,
		MinEdits:    5,
		MinEditors:  3,
		MaxTopShare: 0.5,
		ZThreshold:  4,
		Cooldown:    30 * time.Minute,
		IdleEvict:   24 * time.Hour,
		DedupSize:   200_000,
	}
}

func (c Config) withDefaults() Config {
	d := DefaultConfig()
	if c.Window <= 0 {
		c.Window = d.Window
	}
	if c.BaselineTau <= 0 {
		c.BaselineTau = d.BaselineTau
	}
	if c.MinLambda <= 0 {
		c.MinLambda = d.MinLambda
	}
	if c.MinEdits <= 0 {
		c.MinEdits = d.MinEdits
	}
	if c.MinEditors <= 0 {
		c.MinEditors = d.MinEditors
	}
	if c.MaxTopShare <= 0 {
		c.MaxTopShare = d.MaxTopShare
	}
	if c.ZThreshold <= 0 {
		c.ZThreshold = d.ZThreshold
	}
	if c.Cooldown <= 0 {
		c.Cooldown = d.Cooldown
	}
	if c.IdleEvict <= 0 {
		c.IdleEvict = d.IdleEvict
	}
	if c.DedupSize <= 0 {
		c.DedupSize = d.DedupSize
	}
	return c
}

// Alert is emitted when an article starts spiking, and again (same ID) on each
// new peak while it keeps spiking.
type Alert struct {
	AlertID   string    `json:"alert_id"` // stable per incident: hash(kind, article, start time)
	Kind      string    `json:"kind"`     // "spike" | "edit_war" | "vandalism"
	Status    string    `json:"status"`   // "opened" | "updated"
	Wiki      string    `json:"wiki"`
	Title     string    `json:"title"`
	StartedAt time.Time `json:"started_at"` // event time of the edit that triggered it
	At        time.Time `json:"at"`         // event time of this update
	// spike fields
	Edits     int     `json:"edits,omitempty"`   // human edits in the window
	Editors   int     `json:"editors,omitempty"` // distinct humans in the window
	Expected  float64 `json:"expected,omitempty"`
	Z         float64 `json:"z,omitempty"`
	PeakEdits int     `json:"peak_edits,omitempty"`
	// edit_war / vandalism fields
	Reverts      int      `json:"reverts,omitempty"`
	Participants []string `json:"participants,omitempty"` // the warring pair, or the vandals
}

// ArticleRate is one row of the live trending list.
type ArticleRate struct {
	Wiki     string  `json:"wiki"`
	Title    string  `json:"title"`
	Edits    int     `json:"edits"`
	Editors  int     `json:"editors"`
	Expected float64 `json:"expected"`
	Z        float64 `json:"z"`
	Spiking  bool    `json:"spiking"`
}

type windowEdit struct {
	t      time.Time
	user   string
	undone bool // a revert, or an edit that was reverted: not evidence of news
}

type articleState struct {
	wiki, title string
	window      []windowEdit // oldest first
	base        float64      // decayed count of edits that left the window
	baseAt      time.Time    // time `base` was last decayed to
	lastEdit    time.Time

	active    bool
	alertID   string
	started   time.Time
	peak      int
	lastAbove time.Time // last time it was above threshold
}

// Detector holds per-article state. It is not safe for concurrent use: the
// processor feeds it from a single goroutine (Kafka partitions keep each
// article's edits in order).
type Detector struct {
	cfg      Config
	articles map[string]*articleState
	seen     *idSet
	now      time.Time // latest event time observed (the "watermark")

	Stats Stats
}

// Stats counts what the detector did, for logs and metrics.
type Stats struct {
	Edits, Duplicates, BotEdits, Alerts, Updates int64
}

// New creates a detector.
func New(cfg Config) *Detector {
	cfg = cfg.withDefaults()
	return &Detector{cfg: cfg, articles: map[string]*articleState{}, seen: newIDSet(cfg.DedupSize)}
}

// Config returns the effective configuration.
func (d *Detector) Config() Config { return d.cfg }

// Now is the detector's event-time clock.
func (d *Detector) Now() time.Time { return d.now }

// Tracked is how many articles currently have state.
func (d *Detector) Tracked() int { return len(d.articles) }

// Observe feeds one edit and returns an alert if this edit opened a spike or set
// a new peak for an ongoing one.
func (d *Detector) Observe(e Edit) (Alert, bool) {
	if e.EventID != "" && !d.seen.add(e.EventID) {
		d.Stats.Duplicates++ // at-least-once delivery: we've already counted this edit
		return Alert{}, false
	}
	if e.Bot {
		d.Stats.BotEdits++
		return Alert{}, false
	}
	d.Stats.Edits++
	if e.Time.After(d.now) {
		d.now = e.Time
	}

	st := d.articles[e.Key()]
	if st == nil {
		st = &articleState{wiki: e.Wiki, title: e.Title, baseAt: e.Time}
		d.articles[e.Key()] = st
	}
	d.advance(st, e.Time)
	if e.IsRevert && e.RevertedUser != "" {
		for i := range st.window {
			if st.window[i].user == e.RevertedUser {
				st.window[i].undone = true
			}
		}
	}
	st.window = append(st.window, windowEdit{t: e.Time, user: e.User, undone: e.IsRevert})
	if e.Time.After(st.lastEdit) {
		st.lastEdit = e.Time
	}

	k, editors, lambda, z := d.score(st)
	above := k >= d.cfg.MinEdits && editors >= d.cfg.MinEditors && z >= d.cfg.ZThreshold &&
		float64(st.topEditorEdits()) <= d.cfg.MaxTopShare*float64(k)
	if !above {
		return Alert{}, false
	}

	a := Alert{Kind: "spike", Wiki: st.wiki, Title: st.title, At: e.Time,
		Edits: k, Editors: editors, Expected: round2(lambda), Z: round2(z)}

	if st.active && e.Time.Sub(st.lastAbove) < d.cfg.Cooldown {
		st.lastAbove = e.Time
		if k <= st.peak {
			return Alert{}, false // still spiking, nothing new to say
		}
		st.peak = k
		a.Status, a.AlertID, a.StartedAt, a.PeakEdits = "updated", st.alertID, st.started, k
		d.Stats.Updates++
		return a, true
	}

	st.active, st.started, st.lastAbove, st.peak = true, e.Time, e.Time, k
	st.alertID = alertID("spike", st.wiki, st.title, e.Time)
	a.Status, a.AlertID, a.StartedAt, a.PeakEdits = "opened", st.alertID, e.Time, k
	d.Stats.Alerts++
	return a, true
}

// advance slides the window to time t, moving expired edits into the baseline.
func (d *Detector) advance(st *articleState, t time.Time) {
	cutoff := t.Add(-d.cfg.Window)
	i := 0
	for ; i < len(st.window) && !st.window[i].t.After(cutoff); i++ {
		// The edit leaves the window at t_edit+Window; add it to the baseline then.
		left := st.window[i].t.Add(d.cfg.Window)
		d.decayTo(st, left)
		st.base++
	}
	if i > 0 {
		st.window = append(st.window[:0], st.window[i:]...)
	}
	d.decayTo(st, t)
	if st.active && t.Sub(st.lastAbove) >= d.cfg.Cooldown {
		st.active = false
	}
}

func (d *Detector) decayTo(st *articleState, t time.Time) {
	if dt := t.Sub(st.baseAt); dt > 0 {
		st.base *= math.Exp(-dt.Seconds() / d.cfg.BaselineTau.Seconds())
		st.baseAt = t
	}
}

// topEditorEdits is the number of window edits by the most active editor.
func (st *articleState) topEditorEdits() int {
	counts := make(map[string]int, len(st.window))
	top := 0
	for _, w := range st.window {
		if w.undone {
			continue
		}
		counts[w.user]++
		top = max(top, counts[w.user])
	}
	return top
}

// score returns the window count, distinct editors, expected count λ and z.
// Only edits that still stand are counted; the baseline includes every edit.
func (d *Detector) score(st *articleState) (k, editors int, lambda, z float64) {
	users := make(map[string]struct{}, len(st.window))
	for _, w := range st.window {
		if w.undone {
			continue
		}
		k++
		users[w.user] = struct{}{}
	}
	// base/τ is the decayed estimate of edits per second; times window = per window.
	lambda = st.base / d.cfg.BaselineTau.Seconds() * d.cfg.Window.Seconds()
	l := math.Max(lambda, d.cfg.MinLambda)
	z = (float64(k) - l) / math.Sqrt(l)
	return k, len(users), lambda, z
}

// Trending returns the top n articles by human edits in the current window,
// as of the detector's event-time clock. It also evicts idle articles.
func (d *Detector) Trending(n int) []ArticleRate {
	now := d.now
	out := make([]ArticleRate, 0, 64)
	for key, st := range d.articles {
		d.advance(st, now)
		if len(st.window) == 0 {
			if now.Sub(st.lastEdit) > d.cfg.IdleEvict {
				delete(d.articles, key)
			}
			continue
		}
		k, editors, lambda, z := d.score(st)
		if k == 0 {
			continue // everything in the window was undone
		}
		out = append(out, ArticleRate{Wiki: st.wiki, Title: st.title, Edits: k, Editors: editors,
			Expected: round2(lambda), Z: round2(z), Spiking: st.active})
	}
	// Rank by distinct people first, then edits: five people editing once each is
	// a stronger "something is happening" signal than one person saving five times.
	sort.Slice(out, func(i, j int) bool {
		if out[i].Editors != out[j].Editors {
			return out[i].Editors > out[j].Editors
		}
		if out[i].Edits != out[j].Edits {
			return out[i].Edits > out[j].Edits
		}
		return out[i].Wiki+out[i].Title < out[j].Wiki+out[j].Title
	})
	if len(out) > n {
		out = out[:n]
	}
	return out
}

// alertID is deterministic, so a replayed spike produces the same ID and the
// database write in Phase 3 becomes a harmless upsert instead of a duplicate row.
func alertID(kind, wiki, title string, start time.Time) string {
	h := sha1.Sum([]byte(fmt.Sprintf("%s|%s|%s|%d", kind, wiki, title, start.UnixMilli())))
	return hex.EncodeToString(h[:10])
}

func round2(f float64) float64 { return math.Round(f*100) / 100 }
