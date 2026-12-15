// Package checkpoint persists the stream position (the SSE Last-Event-ID) to disk,
// so a restarted ingester resumes where it stopped instead of losing edits.
//
// In Phase 2 Kafka becomes the source of truth for what was published; this file
// remains the simple, dependency-free way to resume the upstream stream.
package checkpoint

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
)

// Load returns the saved id, or "" if there is none yet.
func Load(path string) (string, error) {
	b, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(string(b)), nil
}

// Save writes id atomically: write a temp file, then rename over the old one.
// A crash mid-write can never leave a half-written (corrupt) checkpoint.
func Save(path, id string) error {
	if id == "" {
		return nil
	}
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, ".checkpoint-*")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name()) // no-op after a successful rename
	if _, err := tmp.WriteString(id + "\n"); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmp.Name(), path)
}
