package recorder

import (
	"errors"
	"io"
	"path/filepath"
	"testing"
)

func TestRoundTrip(t *testing.T) {
	for _, name := range []string{"plain.jsonl", "compressed.jsonl.gz"} {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), name)
			w, err := Create(path)
			if err != nil {
				t.Fatal(err)
			}
			in := []Record{
				{ID: `[{"p":0}]`, Event: "message", Data: []byte(`{"title":"A <b>&</b>"}`)},
				{ID: `[{"p":1}]`, Event: "message", Data: []byte(`{"n":2}`)},
			}
			for _, r := range in {
				if err := w.Write(r); err != nil {
					t.Fatal(err)
				}
			}
			if err := w.Write(Record{Data: []byte("{bad")}); err == nil {
				t.Error("invalid JSON accepted")
			}
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}

			r, err := Open(path)
			if err != nil {
				t.Fatal(err)
			}
			defer r.Close()
			for i, want := range in {
				got, err := r.Next()
				if err != nil {
					t.Fatal(err)
				}
				if got.ID != want.ID || string(got.Data) != string(want.Data) {
					t.Errorf("record %d: got %+v, want %+v", i, got, want)
				}
			}
			if _, err := r.Next(); !errors.Is(err, io.EOF) {
				t.Errorf("want EOF, got %v", err)
			}
		})
	}
}
