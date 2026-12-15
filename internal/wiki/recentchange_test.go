package wiki

import (
	"errors"
	"io"
	"testing"

	"github.com/zaydi08/WikiPulse/internal/recorder"
)

const samplePath = "../../testdata/recentchange_sample.jsonl.gz"

// Every event in the real recorded sample must decode, and the fields we rely
// on downstream must be present. If Wikimedia changes the schema, this fails.
func TestParseRecordedSample(t *testing.T) {
	r, err := recorder.Open(samplePath)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()

	var total, articles, withRevision int
	types := map[string]int{}
	for {
		rec, err := r.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		total++
		rc, err := Parse(rec.Data)
		if err != nil {
			t.Fatalf("event %d: %v", total, err)
		}
		if rec.ID == "" {
			t.Errorf("event %d has no SSE id; resume would break", total)
		}
		if rc.IsCanary() {
			continue
		}
		if rc.Meta.ID == "" || rc.Meta.DT.IsZero() || rc.Wiki == "" || rc.Title == "" {
			t.Errorf("event %d missing core fields: %+v", total, rc.Meta)
		}
		types[rc.Type]++
		if rc.IsArticleEdit() {
			articles++
			if rc.Type == "edit" && rc.Revision != nil && rc.Length != nil {
				withRevision++
			}
		}
	}
	if total == 0 || articles == 0 {
		t.Fatalf("sample looks empty: total=%d articles=%d", total, articles)
	}
	if types["edit"] == 0 {
		t.Errorf("no edits in sample: %v", types)
	}
	if withRevision == 0 {
		t.Error("article edits never carried revision/length; downstream revert detection needs them")
	}
	t.Logf("sample: %d events, %d article edits/creations, types=%v", total, articles, types)
}

func TestCanaryAndHelpers(t *testing.T) {
	rc, err := Parse([]byte(`{"meta":{"domain":"canary","dt":"2026-01-01T00:00:00Z"},"type":"edit","namespace":0,
		"length":{"old":100,"new":40}}`))
	if err != nil {
		t.Fatal(err)
	}
	if !rc.IsCanary() {
		t.Error("canary not detected")
	}
	if rc.SizeDelta() != -60 {
		t.Errorf("SizeDelta = %d", rc.SizeDelta())
	}
	if !rc.IsArticleEdit() {
		t.Error("namespace 0 edit should count as article edit")
	}
	talk, _ := Parse([]byte(`{"type":"edit","namespace":1}`))
	if talk.IsArticleEdit() || talk.SizeDelta() != 0 {
		t.Error("talk page counted as article / nil length mishandled")
	}
	if _, err := Parse([]byte(`{not json`)); err == nil {
		t.Error("malformed JSON accepted")
	}
}
