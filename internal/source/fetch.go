// Package source turns the outside world into observations: conditional HTTP
// polls (http.json, GitHub) and inbound webhook routes.
package source

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/chhoumann/rouse/internal/transition"
)

// Cache holds conditional-GET validators and the last body per URL for one
// subject. It lives in memory: after a restart the first poll refetches, and
// the engine sees unchanged state, so nothing wakes.
type Cache struct {
	mu      sync.Mutex
	entries map[string]entry
}

type entry struct {
	etag, lastModified string
	body               []byte
}

func (c *Cache) load(url string) (entry, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	e, ok := c.entries[url]
	return e, ok
}

func (c *Cache) store(url string, e entry) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.entries == nil {
		c.entries = map[string]entry{}
	}
	c.entries[url] = e
}

// RateLimitError means the upstream asked us to wait until Until.
type RateLimitError struct{ Until time.Time }

func (e *RateLimitError) Error() string {
	return "rate limited until " + e.Until.Format(time.RFC3339)
}

// StatusError is an unexpected HTTP status.
type StatusError struct {
	URL  string
	Code int
	Body string
}

func (e *StatusError) Error() string {
	return fmt.Sprintf("GET %s: %d %s", e.URL, e.Code, e.Body)
}

// Fetcher performs conditional GETs.
type Fetcher struct {
	Client *http.Client
	Now    func() time.Time
}

// maxBody bounds a polled response. It matches the webhook bound: 25 MiB,
// GitHub's documented webhook payload cap, far above any API page we read.
const maxBody = 25 << 20

// Get fetches url, sending the cached validators. fresh is false on 304 Not
// Modified, and body is then the cached body.
func (f *Fetcher) Get(ctx context.Context, cache *Cache, url string, header http.Header) (body []byte, fresh bool, err error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, false, err
	}
	for k, vs := range header {
		req.Header[k] = vs
	}
	prev, cached := cache.load(url)
	if cached {
		if prev.etag != "" {
			req.Header.Set("If-None-Match", prev.etag)
		}
		if prev.lastModified != "" {
			req.Header.Set("If-Modified-Since", prev.lastModified)
		}
	}
	resp, err := f.Client.Do(req)
	if err != nil {
		return nil, false, err
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusNotModified && cached {
		return prev.body, false, nil
	}
	if until, limited := f.rateLimit(resp); limited {
		return nil, false, &RateLimitError{Until: until}
	}
	body, err = io.ReadAll(io.LimitReader(resp.Body, maxBody+1))
	if err != nil {
		return nil, false, err
	}
	if len(body) > maxBody {
		return nil, false, fmt.Errorf("GET %s: body exceeds %d bytes", url, maxBody)
	}
	if resp.StatusCode/100 != 2 {
		return nil, false, &StatusError{URL: url, Code: resp.StatusCode, Body: strings.TrimSpace(string(body[:min(len(body), 200)]))}
	}
	cache.store(url, entry{etag: resp.Header.Get("ETag"), lastModified: resp.Header.Get("Last-Modified"), body: body})
	return body, true, nil
}

// rateLimit reads Retry-After and the X-RateLimit-* convention on 403 and 429.
func (f *Fetcher) rateLimit(resp *http.Response) (time.Time, bool) {
	if resp.StatusCode != http.StatusTooManyRequests && resp.StatusCode != http.StatusForbidden {
		return time.Time{}, false
	}
	now := f.Now()
	if s := resp.Header.Get("Retry-After"); s != "" {
		if secs, err := strconv.Atoi(s); err == nil {
			return now.Add(time.Duration(secs) * time.Second), true
		}
		if at, err := http.ParseTime(s); err == nil {
			return at, true
		}
	}
	if resp.Header.Get("X-RateLimit-Remaining") == "0" {
		if reset, err := strconv.ParseInt(resp.Header.Get("X-RateLimit-Reset"), 10, 64); err == nil {
			return time.Unix(reset, 0), true
		}
	}
	return time.Time{}, false
}

// GetPages fetches every page of a JSON array endpoint by page number, each page conditional on its own
// validators, and returns the items in order. A full page always means
// another page is fetched, so a new item on a later page is never hidden
// behind a 304 on an earlier one. fresh is true if any page changed.
func (f *Fetcher) GetPages(ctx context.Context, cache *Cache, url string, header http.Header, perPage int) (items []any, fresh bool, err error) {
	sep := "?"
	if strings.Contains(url, "?") {
		sep = "&"
	}
	for page := 1; ; page++ {
		body, pageFresh, err := f.Get(ctx, cache, fmt.Sprintf("%s%sper_page=%d&page=%d", url, sep, perPage, page), header)
		if err != nil {
			return nil, false, err
		}
		var batch []any
		if err := transition.Decode(body, &batch); err != nil {
			return nil, false, fmt.Errorf("GET %s: %w", url, err)
		}
		items = append(items, batch...)
		fresh = fresh || pageFresh
		if len(batch) < perPage {
			return items, fresh, nil
		}
	}
}
