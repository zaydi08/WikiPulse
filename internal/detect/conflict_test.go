package detect

import (
	"fmt"
	"testing"
	"time"
)

type cfeeder struct {
	d      *ConflictDetector
	n      int
	alerts []Alert
}

func (f *cfeeder) add(e ConflictEdit, at time.Duration) {
	f.n++
	e.EventID, e.Wiki, e.Time = fmt.Sprint(f.n), "enwiki", t0.Add(at)
	if e.Title == "" {
		e.Title = "Page"
	}
	f.alerts = append(f.alerts, f.d.Observe(e)...)
}

func (f *cfeeder) kinds() map[string]int {
	m := map[string]int{}
	for _, a := range f.alerts {
		if a.Status == "opened" {
			m[a.Kind]++
		}
	}
	return m
}

func rev(by, of string) ConflictEdit { return ConflictEdit{User: by, IsRevert: true, RevertedUser: of} }

func TestEditWarDetected(t *testing.T) {
	f := &cfeeder{d: NewConflict(ConflictConfig{})}
	f.add(ConflictEdit{User: "Alice"}, 0)
	f.add(rev("Bob", "Alice"), 2*time.Minute)
	f.add(rev("Alice", "Bob"), 5*time.Minute)
	if len(f.alerts) != 0 {
		t.Fatal("two reverts are a disagreement, not yet a war")
	}
	f.add(rev("Bob", "Alice"), 9*time.Minute)
	if f.kinds()["edit_war"] != 1 {
		t.Fatalf("A↔B↔A reverts not flagged: %+v", f.alerts)
	}
	a := f.alerts[0]
	if a.Reverts != 3 || len(a.Participants) != 2 || a.Participants[0] != "Alice" || a.Participants[1] != "Bob" {
		t.Errorf("alert = %+v", a)
	}
	f.add(rev("Alice", "Bob"), 12*time.Minute)
	if last := f.alerts[len(f.alerts)-1]; last.Status != "updated" || last.AlertID != a.AlertID || last.Reverts != 4 {
		t.Errorf("4th revert should update the same alert: %+v", last)
	}
}

func TestOneSidedRevertsAreNotAWar(t *testing.T) {
	f := &cfeeder{d: NewConflict(ConflictConfig{})}
	for i := 0; i < 5; i++ { // Bob keeps reverting Alice; Alice never reverts back
		f.add(rev("Bob", "Alice"), time.Duration(i)*time.Minute)
	}
	if f.kinds()["edit_war"] != 0 {
		t.Fatal("one-sided reverts flagged as edit war")
	}
}

func TestWarOutsideWindowIgnored(t *testing.T) {
	f := &cfeeder{d: NewConflict(ConflictConfig{})}
	f.add(rev("Bob", "Alice"), 0)
	f.add(rev("Alice", "Bob"), 50*time.Minute)
	f.add(rev("Bob", "Alice"), 2*time.Hour) // first revert has left the 1 h window
	if f.kinds()["edit_war"] != 0 {
		t.Fatal("reverts spread over 2 hours flagged as a war")
	}
}

func TestVandalismBurst(t *testing.T) {
	f := &cfeeder{d: NewConflict(ConflictConfig{})}
	vandal := "~2026-11111-11"
	for i := 0; i < 3; i++ {
		at := time.Duration(i) * 4 * time.Minute
		f.add(ConflictEdit{User: vandal, Unregistered: true}, at)
		f.add(ConflictEdit{User: "ClueBot NG", Bot: true, IsRevert: true, RevertedUser: vandal, Vandalism: true}, at+time.Minute)
	}
	k := f.kinds()
	if k["vandalism"] != 1 || k["edit_war"] != 0 {
		t.Fatalf("kinds = %v, want one vandalism burst and no war", k)
	}
	if a := f.alerts[0]; a.Reverts != 3 || a.Participants[0] != vandal {
		t.Errorf("alert = %+v", a)
	}
}

// A human fighting a vandal back and forth must be called vandalism, not an edit war.
func TestVandalFightIsNotEditWar(t *testing.T) {
	f := &cfeeder{d: NewConflict(ConflictConfig{})}
	v := "~2026-22222-22"
	for i := 0; i < 3; i++ {
		at := time.Duration(i) * 3 * time.Minute
		f.add(ConflictEdit{User: "Patroller", IsRevert: true, RevertedUser: v, Vandalism: true}, at)
		f.add(ConflictEdit{User: v, Unregistered: true, IsRevert: true, RevertedUser: "Patroller"}, at+time.Minute)
	}
	k := f.kinds()
	if k["edit_war"] != 0 || k["vandalism"] != 1 {
		t.Fatalf("kinds = %v", k)
	}
}

// "Restored revision X" names the restored author, not the reverted one; we infer
// the reverted editor from who edited last.
func TestRestoreInfersRevertedEditor(t *testing.T) {
	f := &cfeeder{d: NewConflict(ConflictConfig{})}
	v := "~2026-33333-33"
	for i := 0; i < 3; i++ {
		at := time.Duration(i) * 5 * time.Minute
		f.add(ConflictEdit{User: v, Unregistered: true}, at)
		f.add(ConflictEdit{User: "Fixer", IsRevert: true}, at+time.Minute) // restore: no name
	}
	if f.kinds()["vandalism"] != 1 {
		t.Fatalf("restores of a logged-out editor's edits not counted: %+v", f.alerts)
	}
}

func TestSelfRevertIgnoredAndSweep(t *testing.T) {
	d := NewConflict(ConflictConfig{})
	for i := 0; i < 5; i++ {
		d.Observe(ConflictEdit{EventID: fmt.Sprint(i), Wiki: "enwiki", Title: "P", User: "Same", IsRevert: true, RevertedUser: "Same", Time: t0})
	}
	if d.Stats.EditWars+d.Stats.VandalBursts != 0 {
		t.Error("self-reverts raised alerts")
	}
	d.Sweep(t0.Add(3 * time.Hour))
	if d.Tracked() != 0 {
		t.Errorf("sweep left %d articles", d.Tracked())
	}
}
