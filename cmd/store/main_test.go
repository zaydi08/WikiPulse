package main

import (
	"errors"
	"io"
	"reflect"
	"testing"

	"github.com/zaydi08/WikiPulse/internal/recorder"
)

func TestDecodeEditsParallelMatchesSerial(t *testing.T) {
	r, err := recorder.Open("../../testdata/recentchange_sample.jsonl.gz")
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	raw := [][]byte{[]byte("not json")} // malformed events are skipped, not fatal
	for {
		rec, err := r.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		raw = append(raw, rec.Data)
	}
	serial, parallel := decodeEdits(raw, 1), decodeEdits(raw, 4)
	if len(serial) == 0 || !reflect.DeepEqual(serial, parallel) {
		t.Fatalf("parallel decode differs: %d vs %d rows", len(parallel), len(serial))
	}
	if got := decodeEdits(nil, 4); len(got) != 0 {
		t.Fatalf("empty input gave %d rows", len(got))
	}
}
