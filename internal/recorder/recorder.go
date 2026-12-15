// Package recorder saves raw stream events to a JSON Lines file and reads them back.
//
// Recording the real stream once lets every test, benchmark and CI run replay
// identical data: deterministic tests, no network, and "faster than real time"
// load tests later. Files ending in .gz are gzip-compressed (~10x smaller).
package recorder

import (
	"bufio"
	"compress/gzip"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
)

// Record is one line of a recording file.
type Record struct {
	ID    string          `json:"id"`    // SSE id (resume position)
	Event string          `json:"event"` // SSE event type
	Data  json.RawMessage `json:"data"`  // the event JSON, byte for byte
}

// Writer appends records to a file.
type Writer struct {
	f   *os.File
	gz  *gzip.Writer
	buf *bufio.Writer
	enc *json.Encoder
	n   int
}

// Create opens path for writing (truncating it).
func Create(path string) (*Writer, error) {
	f, err := os.Create(path)
	if err != nil {
		return nil, err
	}
	w := &Writer{f: f}
	var out io.Writer = f
	if strings.HasSuffix(path, ".gz") {
		w.gz = gzip.NewWriter(f)
		out = w.gz
	}
	w.buf = bufio.NewWriterSize(out, 256<<10)
	w.enc = json.NewEncoder(w.buf)
	w.enc.SetEscapeHTML(false)
	return w, nil
}

// Write appends one record. data must be valid JSON.
func (w *Writer) Write(r Record) error {
	if !json.Valid(r.Data) {
		return errors.New("recorder: data is not valid JSON")
	}
	w.n++
	return w.enc.Encode(r)
}

// Count is how many records were written.
func (w *Writer) Count() int { return w.n }

// Close flushes everything to disk.
func (w *Writer) Close() error {
	errs := []error{w.buf.Flush()}
	if w.gz != nil {
		errs = append(errs, w.gz.Close())
	}
	errs = append(errs, w.f.Close())
	return errors.Join(errs...)
}

// Reader iterates over a recording.
type Reader struct {
	closers []io.Closer
	sc      *bufio.Scanner
	line    int
}

// Open opens a recording made by Writer.
func Open(path string) (*Reader, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	r := &Reader{closers: []io.Closer{f}}
	var in io.Reader = f
	if strings.HasSuffix(path, ".gz") {
		gz, err := gzip.NewReader(f)
		if err != nil {
			f.Close()
			return nil, err
		}
		r.closers = append(r.closers, gz)
		in = gz
	}
	r.sc = bufio.NewScanner(in)
	r.sc.Buffer(make([]byte, 64<<10), 8<<20)
	return r, nil
}

// Next returns the next record, or io.EOF at the end.
func (r *Reader) Next() (Record, error) {
	if !r.sc.Scan() {
		if err := r.sc.Err(); err != nil {
			return Record{}, err
		}
		return Record{}, io.EOF
	}
	r.line++
	var rec Record
	if err := json.Unmarshal(r.sc.Bytes(), &rec); err != nil {
		return Record{}, fmt.Errorf("line %d: %w", r.line, err)
	}
	return rec, nil
}

// Close releases the file.
func (r *Reader) Close() error {
	var errs []error
	for i := len(r.closers) - 1; i >= 0; i-- {
		errs = append(errs, r.closers[i].Close())
	}
	return errors.Join(errs...)
}
