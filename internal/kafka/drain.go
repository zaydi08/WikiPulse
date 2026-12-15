package kafka

import (
	"fmt"
	"log/slog"
	"time"
)

// DrainTimer measures how fast a consumer empties a pre-filled topic. The clock
// starts at the first record, so connecting and joining the group don't count.
type DrainTimer struct {
	start, last time.Time
	records     int64
}

// Done adds a processed batch and reports whether the backlog is empty: no lag,
// and nothing new for a second (other partitions may not have been fetched yet).
func (d *DrainTimer) Done(records int, lag int64) bool {
	now := time.Now()
	if records > 0 {
		if d.start.IsZero() {
			d.start = now // the first batch is excluded from the count below
		} else {
			d.records += int64(records)
		}
		d.last = now
		return false
	}
	return !d.start.IsZero() && lag == 0 && now.Sub(d.last) > time.Second
}

// Report logs the throughput between the first and the last batch.
func (d *DrainTimer) Report(logger *slog.Logger, service string) {
	el := d.last.Sub(d.start)
	logger.Info("drain complete", "service", service, "records", d.records,
		"elapsed", el.Round(time.Millisecond), "records_per_sec", fmt.Sprintf("%.0f", float64(d.records)/el.Seconds()))
}
