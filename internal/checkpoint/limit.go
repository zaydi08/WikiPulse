package checkpoint

import (
	"encoding/json"
	"time"
)

// LimitAge moves a saved position forward so that nothing older than oldest is
// replayed. It returns the id to resume from and whether it had to move.
//
// Wikimedia's id is a JSON list with one timestamp (ms) per data centre. Each is
// moved on its own: during a replay one can be days ahead of the other.
//
// An id we can't read is returned as it is: the server decides what to do with it.
func LimitAge(id string, oldest time.Time) (string, bool) {
	var parts []map[string]any
	if json.Unmarshal([]byte(id), &parts) != nil {
		return id, false
	}
	floor := oldest.UnixMilli()
	moved := false
	for _, p := range parts {
		// No timestamp: positioned by offset. (ms since 1970 fits a float64 exactly.)
		if ts, ok := p["timestamp"].(float64); ok && int64(ts) < floor {
			p["timestamp"] = floor
			moved = true
		}
	}
	if !moved {
		return id, false
	}
	b, err := json.Marshal(parts)
	if err != nil {
		return id, false
	}
	return string(b), true
}
