package checkpoint

import (
	"path/filepath"
	"testing"
)

func TestSaveLoad(t *testing.T) {
	path := filepath.Join(t.TempDir(), "sub", "cp")
	if id, err := Load(path); err != nil || id != "" {
		t.Fatalf("missing file: id=%q err=%v", id, err)
	}
	for _, id := range []string{`[{"timestamp":1}]`, `[{"timestamp":2}]`} {
		if err := Save(path, id); err != nil {
			t.Fatal(err)
		}
		got, err := Load(path)
		if err != nil || got != id {
			t.Fatalf("Load = %q, %v; want %q", got, err, id)
		}
	}
	if err := Save(path, ""); err != nil {
		t.Fatal(err)
	}
	if got, _ := Load(path); got != `[{"timestamp":2}]` {
		t.Errorf("empty Save overwrote checkpoint: %q", got)
	}
}
