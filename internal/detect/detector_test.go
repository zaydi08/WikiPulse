package detect

import (
	"fmt"
	"testing"
	"time"
)

var t0 = time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)

type feeder struct {
	d      *Detector
	n      int
	alerts []Alert
}

func (f *feeder) edit(title, user string, at time.Duration) {
	f.n++
	if a, ok := f.d.Observe(Edit{EventID: fmt.Sprint(f.n), Wiki: "enwiki", Title: title, User: user, Time: t0.Add(at)}); ok {
		f.alerts = append(f.alerts, a)
	}
}

func TestSpikeOpensOnceThenUpdates(t *testing.T) {
	f := &feeder{d: New(Config{})}
	// 8 different people edit within 4 minutes: classic breaking news.
	for i := 0; i < 8; i++ {
		f.edit("Breaking", fmt.Sprintf("user%d", i), time.Duration(i)*30*time.Second)
	}
	if len(f.alerts) == 0 {
		t.Fatal("no alert for 8 editors in 4 minutes")
	}
	first := f.alerts[0]
	if first.Status != "opened" || first.Edits != 5 || first.Editors != 5 {
		t.Errorf("first alert = %+v, want opened at 5 edits/5 editors", first)
	}
	for _, a := range f.alerts[1:] {
		if a.Status != "updated" || a.AlertID != first.AlertID {
			t.Errorf("follow-up should update the same alert: %+v", a)
		}
	}
	if f.d.Stats.Alerts != 1 {
		t.Errorf("opened %d alerts, want 1 (dedup)", f.d.Stats.Alerts)
	}
}

func TestSingleEditorBurstIgnored(t *testing.T) {
	f := &feeder{d: New(Config{})}
	for i := 0; i < 20; i++ { // one person saving 20 small fixes
		f.edit("Typos", "solo", time.Duration(i)*10*time.Second)
	}
	if len(f.alerts) != 0 {
		t.Fatalf("single-editor burst alerted: %+v", f.alerts[0])
	}
}

func TestOneDominantEditorIgnored(t *testing.T) {
	f := &feeder{d: New(Config{})}
	// One editor makes 6 of 8 edits; two others drop by. Busy editor, not news.
	users := []string{"busy", "busy", "a", "busy", "busy", "b", "busy", "busy"}
	for i, u := range users {
		f.edit("Solo-ish", u, time.Duration(i)*30*time.Second)
	}
	if len(f.alerts) != 0 {
		t.Fatalf("dominated window alerted: %+v", f.alerts[0])
	}
}

func TestBotsIgnored(t *testing.T) {
	d := New(Config{})
	for i := 0; i < 20; i++ {
		if _, ok := d.Observe(Edit{EventID: fmt.Sprint(i), Wiki: "enwiki", Title: "X", User: fmt.Sprintf("Bot%d", i), Bot: true, Time: t0.Add(time.Duration(i) * time.Second)}); ok {
			t.Fatal("bot edits triggered an alert")
		}
	}
	if d.Stats.BotEdits != 20 || d.Tracked() != 0 {
		t.Errorf("stats = %+v tracked = %d", d.Stats, d.Tracked())
	}
}

func TestDuplicatesCountedOnce(t *testing.T) {
	d := New(Config{})
	e := Edit{EventID: "same", Wiki: "enwiki", Title: "X", User: "a", Time: t0}
	d.Observe(e)
	d.Observe(e)
	if d.Stats.Edits != 1 || d.Stats.Duplicates != 1 {
		t.Errorf("stats = %+v", d.Stats)
	}
}

// An article that is *always* busy (e.g. a live sports page) shouldn't alert at
// its normal pace, but should when its pace jumps well beyond it.
func TestBaselineSuppressesBusyArticle(t *testing.T) {
	f := &feeder{d: New(Config{})}
	// 6 hours at ~6 edits per 10 min from rotating editors.
	at := time.Duration(0)
	for ; at < 6*time.Hour; at += 100 * time.Second {
		f.edit("Busy", fmt.Sprintf("u%d", int(at/time.Second)%7), at)
	}
	opened := 0
	for _, a := range f.alerts {
		if a.Status == "opened" && a.At.After(t0.Add(2*time.Hour)) {
			opened++
		}
	}
	if opened != 0 {
		t.Errorf("busy article alerted %d times after its baseline was learned", opened)
	}
	// Now a surge: 30 edits in 5 minutes.
	before := f.d.Stats.Alerts
	for i := 0; i < 30; i++ {
		f.edit("Busy", fmt.Sprintf("surge%d", i), at+time.Duration(i)*10*time.Second)
	}
	if f.d.Stats.Alerts == before {
		t.Error("surge on a busy article was missed")
	}
}

func TestCooldownAllowsNewSpikeLater(t *testing.T) {
	f := &feeder{d: New(Config{})}
	burst := func(start time.Duration) {
		for i := 0; i < 6; i++ {
			f.edit("Twice", fmt.Sprintf("u%d", i), start+time.Duration(i)*20*time.Second)
		}
	}
	burst(0)
	burst(3 * time.Hour)
	ids := map[string]bool{}
	for _, a := range f.alerts {
		if a.Status == "opened" {
			ids[a.AlertID] = true
		}
	}
	if len(ids) != 2 {
		t.Errorf("want 2 separate spikes, got %d", len(ids))
	}
}

func TestReplayIsDeterministic(t *testing.T) {
	run := func() []Alert {
		f := &feeder{d: New(Config{})}
		for i := 0; i < 10; i++ {
			f.edit("Det", fmt.Sprintf("u%d", i), time.Duration(i)*time.Minute/2)
		}
		return f.alerts
	}
	a, b := run(), run()
	if len(a) == 0 || len(a) != len(b) || a[0].AlertID != b[0].AlertID {
		t.Fatal("same input produced different alerts")
	}
}

func TestTrendingOrdersAndEvicts(t *testing.T) {
	d := New(Config{IdleEvict: time.Hour})
	add := func(title string, n int, at time.Duration) {
		for i := 0; i < n; i++ {
			d.Observe(Edit{EventID: fmt.Sprint(title, i, at), Wiki: "enwiki", Title: title, User: fmt.Sprint(i), Time: t0.Add(at)})
		}
	}
	add("Old", 3, 0)
	add("Hot", 4, 2*time.Hour)  // 4 editors
	add("Warm", 2, 2*time.Hour) // 2 editors
	for i := 0; i < 6; i++ {    // one person, 6 saves: busy, but fewer people than Hot
		d.Observe(Edit{EventID: fmt.Sprint("solo", i), Wiki: "enwiki", Title: "Solo", User: "same", Time: t0.Add(2 * time.Hour)})
	}
	top := d.Trending(10)
	if len(top) != 3 || top[0].Title != "Hot" || top[1].Title != "Warm" || top[2].Title != "Solo" {
		t.Fatalf("trending = %+v", top)
	}
	if d.Tracked() != 3 {
		t.Errorf("idle article not evicted: tracked=%d", d.Tracked())
	}
}

func TestIDSetBounded(t *testing.T) {
	s := newIDSet(3)
	for _, id := range []string{"a", "b", "c", "d"} {
		s.add(id)
	}
	if len(s.set) != 3 || !s.add("a") || s.add("d") {
		t.Error("ring set did not evict oldest / remember newest")
	}
}

func TestVandalismCleanupIsNotNews(t *testing.T) {
	d := New(Config{})
	// One vandal, reverted each time by a different patroller: 4 people, 6 edits.
	for i := 0; i < 6; i++ {
		e := Edit{EventID: fmt.Sprint(i), Wiki: "enwiki", Title: "Ski", User: "vandal", Time: t0.Add(time.Duration(i) * time.Minute)}
		if i%2 == 1 {
			e.User, e.IsRevert, e.RevertedUser = fmt.Sprintf("patroller%d", i), true, "vandal"
		}
		if a, ok := d.Observe(e); ok {
			t.Fatalf("cleanup alerted as a spike: %+v", a)
		}
	}
	if tr := d.Trending(10); len(tr) != 0 {
		t.Errorf("undone edits should not trend: %+v", tr)
	}
}

func TestNewsSurvivesSomeVandalism(t *testing.T) {
	d := New(Config{})
	opened := false
	for i, u := range []string{"a", "vandal", "patroller", "b", "c", "d", "e"} {
		e := Edit{EventID: fmt.Sprint(i), Wiki: "enwiki", Title: "Breaking", User: u, Time: t0.Add(time.Duration(i) * 30 * time.Second)}
		if u == "patroller" {
			e.IsRevert, e.RevertedUser = true, "vandal"
		}
		a, ok := d.Observe(e)
		if opened = opened || ok; ok && (a.Edits != 5 || a.Editors != 5) {
			t.Errorf("counts should exclude the vandal and the patroller: %+v", a)
		}
	}
	if !opened {
		t.Error("five genuine editors should still alert")
	}
}
