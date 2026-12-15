package api

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

// Pageviews enriches an article with how many people read it, from the
// Wikimedia Pageviews REST API (no key; descriptive User-Agent required):
//
//	https://wikimedia.org/api/rest_v1/metrics/pageviews/per-article/{project}/all-access/user/{article}/daily/{start}/{end}
//
// Daily data lands with a delay of hours, so it answers "is this article
// normally popular, and did readers spike too?", not "what's happening this
// minute". Responses are cached in Redis for 6 hours to be polite.
type Pageviews struct {
	HTTP      *http.Client
	Redis     *redis.Client
	UserAgent string
	BaseURL   string // overridable in tests
	Now       func() time.Time
}

// DayViews is one day of views.
type DayViews struct {
	Date  string `json:"date"` // YYYY-MM-DD
	Views int64  `json:"views"`
}

// project maps "enwiki" → "en.wikipedia". Only Wikipedias are supported.
func project(wiki string) (string, bool) {
	lang, ok := strings.CutSuffix(wiki, "wiki")
	if !ok || lang == "" || strings.ContainsAny(lang, "._") || lang == "commons" || lang == "wikidata" || lang == "meta" || lang == "species" {
		return "", false
	}
	return lang + ".wikipedia", true
}

// Daily returns views for the last 30 complete days.
func (p *Pageviews) Daily(ctx context.Context, wiki, title string) ([]DayViews, error) {
	proj, ok := project(wiki)
	if !ok {
		return nil, fmt.Errorf("pageviews only cover Wikipedias, not %s", wiki)
	}
	key := "cache:pageviews:" + wiki + ":" + title
	if raw, err := p.Redis.Get(ctx, key).Bytes(); err == nil {
		var out []DayViews
		if json.Unmarshal(raw, &out) == nil {
			return out, nil
		}
	}

	now := time.Now
	if p.Now != nil {
		now = p.Now
	}
	end := now().UTC().AddDate(0, 0, -1)
	start := end.AddDate(0, 0, -29)
	base := p.BaseURL
	if base == "" {
		base = "https://wikimedia.org/api/rest_v1"
	}
	article := url.PathEscape(strings.ReplaceAll(title, " ", "_"))
	u := fmt.Sprintf("%s/metrics/pageviews/per-article/%s/all-access/user/%s/daily/%s/%s",
		base, proj, article, start.Format("20060102"), end.Format("20060102"))

	ctx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("User-Agent", p.UserAgent)
	resp, err := p.HTTP.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	out := []DayViews{}
	switch resp.StatusCode {
	case http.StatusOK:
		var body struct {
			Items []struct {
				Timestamp string `json:"timestamp"` // YYYYMMDDHH
				Views     int64  `json:"views"`
			} `json:"items"`
		}
		if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
			return nil, err
		}
		for _, it := range body.Items {
			if len(it.Timestamp) >= 8 {
				d := it.Timestamp[:4] + "-" + it.Timestamp[4:6] + "-" + it.Timestamp[6:8]
				out = append(out, DayViews{Date: d, Views: it.Views})
			}
		}
	case http.StatusNotFound:
		// New article, or no views in range: an empty series, not an error.
	default:
		return nil, fmt.Errorf("pageviews API returned %s", resp.Status)
	}
	if raw, err := json.Marshal(out); err == nil {
		p.Redis.Set(ctx, key, raw, 6*time.Hour)
	}
	return out, nil
}
