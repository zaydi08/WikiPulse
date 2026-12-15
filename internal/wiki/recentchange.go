// Package wiki models events from Wikimedia's "recentchange" stream.
//
// Schema: https://schema.wikimedia.org/#!/primary/jsonschema/mediawiki/recentchange
// We only decode the fields WikiPulse uses; unknown fields are ignored.
package wiki

import (
	"encoding/json"
	"fmt"
	"time"
)

// RecentChange is one change on any Wikimedia wiki.
type RecentChange struct {
	Meta struct {
		ID     string    `json:"id"`     // unique per event (UUID): our dedup key later
		DT     time.Time `json:"dt"`     // when the event happened
		Domain string    `json:"domain"` // "canary" marks synthetic monitoring events
		Stream string    `json:"stream"`
	} `json:"meta"`
	ID         int64  `json:"id"`   // recentchanges row id on that wiki
	Type       string `json:"type"` // edit | new | log | categorize | external
	Namespace  int    `json:"namespace"`
	Title      string `json:"title"`
	TitleURL   string `json:"title_url"`
	Comment    string `json:"comment"`
	Timestamp  int64  `json:"timestamp"` // unix seconds
	User       string `json:"user"`
	Bot        bool   `json:"bot"`
	Minor      bool   `json:"minor"`
	Patrolled  bool   `json:"patrolled"`
	ServerName string `json:"server_name"`
	Wiki       string `json:"wiki"` // e.g. "enwiki"
	Length     *struct {
		Old int `json:"old"`
		New int `json:"new"`
	} `json:"length,omitempty"`
	Revision *struct {
		Old int64 `json:"old"`
		New int64 `json:"new"`
	} `json:"revision,omitempty"`
	LogType   string `json:"log_type,omitempty"`
	LogAction string `json:"log_action,omitempty"`
}

// Parse decodes one event's JSON payload.
func Parse(data []byte) (RecentChange, error) {
	var rc RecentChange
	if err := json.Unmarshal(data, &rc); err != nil {
		return rc, fmt.Errorf("decode recentchange: %w", err)
	}
	return rc, nil
}

// IsCanary reports whether this is a synthetic event Wikimedia injects to monitor
// the pipeline. The EventStreams docs say to discard these.
func (rc RecentChange) IsCanary() bool { return rc.Meta.Domain == "canary" }

// IsArticleEdit is true for edits/creations of encyclopedia articles (namespace 0),
// which is what breaking-news detection cares about.
func (rc RecentChange) IsArticleEdit() bool {
	return rc.Namespace == 0 && (rc.Type == "edit" || rc.Type == "new")
}

// SizeDelta is bytes added (+) or removed (-). Big negative deltas often mean blanking.
func (rc RecentChange) SizeDelta() int {
	if rc.Length == nil {
		return 0
	}
	return rc.Length.New - rc.Length.Old
}
