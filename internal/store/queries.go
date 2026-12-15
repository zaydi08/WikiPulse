package store

import (
	"context"
	"time"
)

// Detection is a stored incident as the API returns it.
type Detection struct {
	AlertID      string    `json:"alert_id"`
	Kind         string    `json:"kind"`
	Wiki         string    `json:"wiki"`
	Title        string    `json:"title"`
	StartedAt    time.Time `json:"started_at"`
	LastAt       time.Time `json:"last_at"`
	StoredAt     time.Time `json:"stored_at"`
	Updates      int       `json:"updates"`
	PeakEdits    *int      `json:"peak_edits,omitempty"`
	Editors      *int      `json:"editors,omitempty"`
	Expected     *float64  `json:"expected,omitempty"`
	Z            *float64  `json:"z,omitempty"`
	Reverts      *int      `json:"reverts,omitempty"`
	Participants []string  `json:"participants,omitempty"`
}

const detectionCols = `alert_id, kind, wiki, title, started_at, last_at, stored_at, updates,
	peak_edits, editors, expected, z, reverts, participants`

// RecentDetections returns incidents newest first, optionally of one kind and
// older than `before` (keyset pagination: stable and fast, unlike OFFSET).
// Served by detections_last_at_idx / detections_kind_last_at_idx.
func (db *DB) RecentDetections(ctx context.Context, kind string, before time.Time, limit int) ([]Detection, error) {
	if before.IsZero() {
		before = time.Now().Add(time.Hour)
	}
	rows, err := db.Pool.Query(ctx, `SELECT `+detectionCols+` FROM detections
		WHERE ($1 = '' OR kind = $1) AND last_at < $2
		ORDER BY last_at DESC LIMIT $3`, kind, before, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []Detection{}
	for rows.Next() {
		var d Detection
		if err := rows.Scan(&d.AlertID, &d.Kind, &d.Wiki, &d.Title, &d.StartedAt, &d.LastAt, &d.StoredAt, &d.Updates,
			&d.PeakEdits, &d.Editors, &d.Expected, &d.Z, &d.Reverts, &d.Participants); err != nil {
			return nil, err
		}
		out = append(out, d)
	}
	return out, rows.Err()
}

// ArticleDetections lists incidents for one article (detections_article_idx).
func (db *DB) ArticleDetections(ctx context.Context, wiki, title string, limit int) ([]Detection, error) {
	rows, err := db.Pool.Query(ctx, `SELECT `+detectionCols+` FROM detections
		WHERE wiki = $1 AND title = $2 ORDER BY started_at DESC LIMIT $3`, wiki, title, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []Detection{}
	for rows.Next() {
		var d Detection
		if err := rows.Scan(&d.AlertID, &d.Kind, &d.Wiki, &d.Title, &d.StartedAt, &d.LastAt, &d.StoredAt, &d.Updates,
			&d.PeakEdits, &d.Editors, &d.Expected, &d.Z, &d.Reverts, &d.Participants); err != nil {
			return nil, err
		}
		out = append(out, d)
	}
	return out, rows.Err()
}

// MinuteBucket is one minute of an article's activity.
type MinuteBucket struct {
	Minute     time.Time `json:"minute"`
	HumanEdits int       `json:"human_edits"`
	BotEdits   int       `json:"bot_edits"`
	Editors    int       `json:"editors"`
	Reverts    int       `json:"reverts"`
}

// ArticleHistory is the query tuned in migration 002 (see docs/performance.md).
func (db *DB) ArticleHistory(ctx context.Context, wiki, title string, since time.Duration) ([]MinuteBucket, error) {
	rows, err := db.Pool.Query(ctx, `
		SELECT time_bucket('1 minute', event_time) AS minute,
		       count(*) FILTER (WHERE NOT is_bot),
		       count(*) FILTER (WHERE is_bot),
		       count(DISTINCT user_name),
		       count(*) FILTER (WHERE is_revert)
		FROM edits
		WHERE wiki = $1 AND title = $2 AND event_time > now() - $3::interval
		GROUP BY 1 ORDER BY 1`, wiki, title, since)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []MinuteBucket{}
	for rows.Next() {
		var b MinuteBucket
		if err := rows.Scan(&b.Minute, &b.HumanEdits, &b.BotEdits, &b.Editors, &b.Reverts); err != nil {
			return nil, err
		}
		out = append(out, b)
	}
	return out, rows.Err()
}

// RecentEdit is one row of an article's latest edits.
type RecentEdit struct {
	EventTime    time.Time `json:"event_time"`
	User         string    `json:"user"`
	Bot          bool      `json:"bot"`
	Unregistered bool      `json:"unregistered"`
	Delta        *int      `json:"delta,omitempty"`
	IsRevert     bool      `json:"is_revert"`
	Comment      string    `json:"comment"`
	RevID        *int64    `json:"rev_id,omitempty"`
}

// ArticleRecentEdits returns the newest edits of one article (same index).
func (db *DB) ArticleRecentEdits(ctx context.Context, wiki, title string, limit int) ([]RecentEdit, error) {
	rows, err := db.Pool.Query(ctx, `
		SELECT event_time, user_name, is_bot, is_unregistered, len_new - len_old, is_revert, coalesce(comment, ''), rev_id
		FROM edits WHERE wiki = $1 AND title = $2
		ORDER BY event_time DESC LIMIT $3`, wiki, title, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []RecentEdit{}
	for rows.Next() {
		var e RecentEdit
		if err := rows.Scan(&e.EventTime, &e.User, &e.Bot, &e.Unregistered, &e.Delta, &e.IsRevert, &e.Comment, &e.RevID); err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

// Stats is the headline numbers for the dashboard.
type Stats struct {
	EditsLastHour      int64            `json:"edits_last_hour"` // article edits, all wikis
	EditsLast5Min      int64            `json:"edits_last_5min"`
	HumanEditsLastHour int64            `json:"human_edits_last_hour"` // all wikis
	WikisLastHour      int64            `json:"wikis_last_hour"`
	LatestEditAt       *time.Time       `json:"latest_edit_at,omitempty"`
	DetectionsLast24h  map[string]int64 `json:"detections_last_24h"`
	TotalEditsStored   int64            `json:"total_edits_stored"`
}

// Stats is a handful of aggregates; the API caches the result in Redis briefly.
func (db *DB) Stats(ctx context.Context) (Stats, error) {
	s := Stats{DetectionsLast24h: map[string]int64{"spike": 0, "edit_war": 0, "vandalism": 0}}
	err := db.Pool.QueryRow(ctx, `
		SELECT count(*),
		       count(*) FILTER (WHERE event_time > now() - interval '5 minutes'),
		       count(*) FILTER (WHERE NOT is_bot),
		       count(DISTINCT wiki),
		       max(event_time)
		FROM edits WHERE event_time > now() - interval '1 hour'`).
		Scan(&s.EditsLastHour, &s.EditsLast5Min, &s.HumanEditsLastHour, &s.WikisLastHour, &s.LatestEditAt)
	if err != nil {
		return s, err
	}
	// Approximate total from TimescaleDB's catalog: exact count(*) over millions of rows is slow.
	if err := db.Pool.QueryRow(ctx, `SELECT coalesce(approximate_row_count('edits'), 0)`).Scan(&s.TotalEditsStored); err != nil {
		return s, err
	}
	rows, err := db.Pool.Query(ctx, `SELECT kind, count(*) FROM detections WHERE last_at > now() - interval '24 hours' GROUP BY kind`)
	if err != nil {
		return s, err
	}
	defer rows.Close()
	for rows.Next() {
		var k string
		var n int64
		if err := rows.Scan(&k, &n); err != nil {
			return s, err
		}
		s.DetectionsLast24h[k] = n
	}
	return s, rows.Err()
}
