package detect

import (
	"sort"
	"time"

	"github.com/zaydi08/WikiPulse/internal/wiki"
)

// ConflictDetector finds two patterns made of reverts:
//
//   - Edit war: two people repeatedly undoing each other on one article. Rule:
//     within EditWarWindow, some pair of human editors A and B where A reverted B
//     AND B reverted A, with at least EditWarMinReverts reverts between them.
//     (Wikipedia's own "three-revert rule" is the inspiration.) Reverts labelled
//     as vandalism fighting, or made by bots, don't count: that's cleanup, not a war.
//
//   - Vandalism burst: an article being hit by bad edits that keep getting
//     reverted. Rule: within VandalWindow, at least VandalMinReverts reverts that
//     look like vandalism cleanup: the reverter said so ("vandalism",
//     "disruptive", ...), the reverter is an anti-vandal bot, or the reverted
//     editor was logged out (temporary account / IP).
//
// Like the spike detector it runs on event time and emits stable alert IDs.
type ConflictDetector struct {
	cfg      ConflictConfig
	articles map[string]*conflictState
	seen     *idSet
	Stats    ConflictStats
}

// ConflictConfig tunes both rules. Zero values use defaults.
type ConflictConfig struct {
	EditWarWindow     time.Duration
	EditWarMinReverts int
	VandalWindow      time.Duration
	VandalMinReverts  int
	Cooldown          time.Duration
	DedupSize         int
}

func DefaultConflictConfig() ConflictConfig {
	return ConflictConfig{
		EditWarWindow:     time.Hour,
		EditWarMinReverts: 3,
		VandalWindow:      30 * time.Minute,
		VandalMinReverts:  3,
		Cooldown:          time.Hour,
		DedupSize:         200_000,
	}
}

type ConflictStats struct {
	Reverts, EditWars, VandalBursts, Updates int64
}

// ConflictEdit is one edit with what we know about reverting.
type ConflictEdit struct {
	EventID      string
	Wiki, Title  string
	User         string
	Bot          bool
	Unregistered bool // temp account or IP
	Time         time.Time
	IsRevert     bool
	RevertedUser string // may be "" when the summary doesn't name anyone
	Vandalism    bool   // reverter labelled it vandalism/disruptive
}

type revertEvent struct {
	t                  time.Time
	by, of             string
	byBot, vandalClean bool
}

type openAlert struct {
	id        string
	started   time.Time
	lastSeen  time.Time
	lastCount int
}

type conflictState struct {
	wiki, title    string
	reverts        []revertEvent // oldest first
	lastEditor     string
	lastEditorAnon bool
	lastEditAt     time.Time
	war, vandal    *openAlert
}

func NewConflict(cfg ConflictConfig) *ConflictDetector {
	d := DefaultConflictConfig()
	if cfg.EditWarWindow <= 0 {
		cfg.EditWarWindow = d.EditWarWindow
	}
	if cfg.EditWarMinReverts <= 0 {
		cfg.EditWarMinReverts = d.EditWarMinReverts
	}
	if cfg.VandalWindow <= 0 {
		cfg.VandalWindow = d.VandalWindow
	}
	if cfg.VandalMinReverts <= 0 {
		cfg.VandalMinReverts = d.VandalMinReverts
	}
	if cfg.Cooldown <= 0 {
		cfg.Cooldown = d.Cooldown
	}
	if cfg.DedupSize <= 0 {
		cfg.DedupSize = d.DedupSize
	}
	return &ConflictDetector{cfg: cfg, articles: map[string]*conflictState{}, seen: newIDSet(cfg.DedupSize)}
}

// Tracked is how many articles have revert state.
func (d *ConflictDetector) Tracked() int { return len(d.articles) }

// Observe feeds one edit (bots included: anti-vandal bots matter here) and returns
// any alerts it opened or updated.
func (d *ConflictDetector) Observe(e ConflictEdit) []Alert {
	if e.EventID != "" && !d.seen.add(e.EventID) {
		return nil
	}
	key := e.Wiki + ":" + e.Title
	st := d.articles[key]
	if !e.IsRevert {
		// Only remember the last editor (to know who a nameless "restore" undid).
		if st != nil {
			st.lastEditor, st.lastEditorAnon, st.lastEditAt = e.User, e.Unregistered, e.Time
		} else if e.Unregistered {
			// Logged-out edits are the usual vandalism target: start tracking cheaply.
			d.articles[key] = &conflictState{wiki: e.Wiki, title: e.Title, lastEditor: e.User, lastEditorAnon: true, lastEditAt: e.Time}
		}
		return nil
	}
	if st == nil {
		st = &conflictState{wiki: e.Wiki, title: e.Title}
		d.articles[key] = st
	}
	d.Stats.Reverts++

	of, ofAnon := e.RevertedUser, e.RevertedUser != "" && wiki.IsUnregistered(e.RevertedUser)
	if of == "" && st.lastEditor != e.User {
		of, ofAnon = st.lastEditor, st.lastEditorAnon // "restored revision X" undid whoever edited last
	}
	st.lastEditor, st.lastEditorAnon, st.lastEditAt = e.User, e.Unregistered, e.Time
	if of == "" || of == e.User {
		return nil // self-revert or unknown target: not evidence of conflict
	}
	st.reverts = append(st.reverts, revertEvent{
		t: e.Time, by: e.User, of: of, byBot: e.Bot,
		vandalClean: e.Vandalism || e.Bot || ofAnon,
	})
	d.expire(st, e.Time)

	var out []Alert
	if a, ok := d.checkWar(st, e.Time); ok {
		out = append(out, a)
	}
	if a, ok := d.checkVandal(st, e.Time); ok {
		out = append(out, a)
	}
	return out
}

func (d *ConflictDetector) expire(st *conflictState, now time.Time) {
	keep := max(d.cfg.EditWarWindow, d.cfg.VandalWindow)
	i := 0
	for i < len(st.reverts) && now.Sub(st.reverts[i].t) > keep {
		i++
	}
	st.reverts = st.reverts[i:]
}

func (d *ConflictDetector) checkWar(st *conflictState, now time.Time) (Alert, bool) {
	type pair struct{ a, b string }
	counts := map[pair][2]int{} // [a->b, b->a]
	for _, r := range st.reverts {
		if now.Sub(r.t) > d.cfg.EditWarWindow || r.byBot || r.vandalClean {
			continue
		}
		p, dir := pair{r.by, r.of}, 0
		if r.of < r.by {
			p, dir = pair{r.of, r.by}, 1
		}
		c := counts[p]
		c[dir]++
		counts[p] = c
	}
	best, bestTotal := pair{}, 0
	for p, c := range counts {
		if c[0] > 0 && c[1] > 0 && c[0]+c[1] > bestTotal {
			best, bestTotal = p, c[0]+c[1]
		}
	}
	if bestTotal < d.cfg.EditWarMinReverts {
		return Alert{}, false
	}
	return d.emit(st, &st.war, "edit_war", now, bestTotal, []string{best.a, best.b})
}

func (d *ConflictDetector) checkVandal(st *conflictState, now time.Time) (Alert, bool) {
	n := 0
	vandals := map[string]bool{}
	for _, r := range st.reverts {
		if now.Sub(r.t) <= d.cfg.VandalWindow && r.vandalClean {
			n++
			vandals[r.of] = true
		}
	}
	if n < d.cfg.VandalMinReverts {
		return Alert{}, false
	}
	names := make([]string, 0, len(vandals))
	for v := range vandals {
		names = append(names, v)
	}
	sort.Strings(names)
	return d.emit(st, &st.vandal, "vandalism", now, n, names)
}

// emit opens a new alert or updates the open one when the revert count grows.
func (d *ConflictDetector) emit(st *conflictState, slot **openAlert, kind string, now time.Time, reverts int, people []string) (Alert, bool) {
	a := Alert{Kind: kind, Wiki: st.wiki, Title: st.title, At: now, Reverts: reverts, Participants: people}
	if o := *slot; o != nil && now.Sub(o.lastSeen) < d.cfg.Cooldown {
		o.lastSeen = now
		if reverts <= o.lastCount {
			return Alert{}, false
		}
		o.lastCount = reverts
		a.AlertID, a.Status, a.StartedAt = o.id, "updated", o.started
		d.Stats.Updates++
		return a, true
	}
	o := &openAlert{id: alertID(kind, st.wiki, st.title, now), started: now, lastSeen: now, lastCount: reverts}
	*slot = o
	a.AlertID, a.Status, a.StartedAt = o.id, "opened", now
	if kind == "edit_war" {
		d.Stats.EditWars++
	} else {
		d.Stats.VandalBursts++
	}
	return a, true
}

// Sweep drops articles with no recent reverts. Call periodically.
func (d *ConflictDetector) Sweep(now time.Time) {
	keep := max(d.cfg.EditWarWindow, d.cfg.VandalWindow, d.cfg.Cooldown)
	for k, st := range d.articles {
		d.expire(st, now)
		if len(st.reverts) == 0 && now.Sub(st.lastEditAt) > d.cfg.VandalWindow && (st.war == nil || now.Sub(st.war.lastSeen) > keep) &&
			(st.vandal == nil || now.Sub(st.vandal.lastSeen) > keep) {
			delete(d.articles, k)
		}
	}
}
