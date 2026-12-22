// Package source turns the outside world into observations: conditional HTTP
// polls (http.json, GitHub) and inbound webhook routes.
package source

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/chhoumann/rouse/internal/redact"
	"github.com/chhoumann/rouse/internal/transition"
)

// MaxBody bounds a polled response and a webhook payload: 25 MiB, GitHub's
// documented webhook payload cap.
const MaxBody = 25 << 20

// Cache holds one subject's ephemeral HTTP conditional-GET validators and
// bodies by URL. A poll works on the cache Next returns (safe for concurrent
// requests within that poll). The caller keeps that cache only once the poll's
// result is committed, so a failed poll never moves a validator past a change
// it did not report.
type Cache struct {
	mu            sync.Mutex
	prev, entries map[string]entry
}

type entry struct {
	etag, lastModified string
	body               []byte
	notFound           bool
}

// Next starts a poll that reads c, which may be nil.
func (c *Cache) Next() *Cache {
	next := &Cache{}
	if c != nil {
		c.mu.Lock()
		next.prev = c.entries
		c.mu.Unlock()
	}
	return next
}

// Seal drops the entries the poll did not visit, such as the checks of a
// head commit the PR has moved past.
func (c *Cache) Seal() {
	c.mu.Lock()
	c.prev = nil
	c.mu.Unlock()
}

func (c *Cache) load(url string) (entry, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if e, ok := c.entries[url]; ok {
		return e, true
	}
	e, ok := c.prev[url]
	return e, ok
}

func (c *Cache) store(url string, e entry) {
	c.mu.Lock()
	if c.entries == nil {
		c.entries = map[string]entry{}
	}
	c.entries[url] = e
	c.mu.Unlock()
}

// RateLimitError means the upstream asked us to wait until Until. A zero
// Until means it gave no time.
type RateLimitError struct{ Until time.Time }

func (e *RateLimitError) Error() string {
	if e.Until.IsZero() {
		return "rate limited"
	}
	return "rate limited until " + e.Until.Format(time.RFC3339)
}

type StatusError struct {
	URL  string
	Code int
	Body string
}

func (e *StatusError) Error() string {
	return fmt.Sprintf("GET %s: %d %s", e.URL, e.Code, e.Body)
}

type Fetcher struct {
	Client *http.Client
	Now    func() time.Time
}

// NewFetcher returns a Fetcher whose client follows redirects only within
// one origin, so a redirect never carries request headers to another host.
func NewFetcher(timeout time.Duration, now func() time.Time) *Fetcher {
	return &Fetcher{Now: now, Client: &http.Client{Timeout: timeout, CheckRedirect: sameOrigin}}
}

func sameOrigin(req *http.Request, via []*http.Request) error {
	if len(via) >= 10 { // net/http's own limit
		return errors.New("stopped after 10 redirects")
	}
	if from := via[0].URL; req.URL.Scheme != from.Scheme || req.URL.Host != from.Host {
		return fmt.Errorf("refusing a redirect to another origin: %s", redact.URL(req.URL.String()))
	}
	return nil
}

// Get fetches url, sending the cached validators. fresh is false on 304 Not
// Modified, and body is then the cached body. Errors name url without its
// credentials and never quote a credential the request sent.
func (f *Fetcher) Get(ctx context.Context, cache *Cache, url string, header http.Header) (body []byte, fresh bool, err error) {
	shown := redact.URL(url)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, false, fmt.Errorf("GET %s: bad request", shown)
	}
	for k, vs := range header {
		req.Header[k] = slices.Clone(vs)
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
		return nil, false, fmt.Errorf("GET %s: %w", shown, redactErr(unwrapURL(err), url, header))
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusNotModified && cached && !prev.notFound {
		cache.store(url, prev)
		return prev.body, false, nil
	}
	body, err = io.ReadAll(io.LimitReader(resp.Body, MaxBody+1))
	if err != nil {
		return nil, false, fmt.Errorf("GET %s: %w", shown, redactErr(err, url, header))
	}
	if len(body) > MaxBody {
		return nil, false, fmt.Errorf("GET %s: body exceeds %d bytes", shown, MaxBody)
	}
	if until, limited := f.rateLimit(resp, body); limited {
		return nil, false, &RateLimitError{Until: until}
	}
	if resp.StatusCode/100 != 2 {
		return nil, false, &StatusError{URL: shown, Code: resp.StatusCode, Body: excerpt(body, url, header)}
	}
	cache.store(url, entry{etag: resp.Header.Get("ETag"), lastModified: resp.Header.Get("Last-Modified"), body: body})
	return body, true, nil
}

func unwrapURL(err error) error {
	var uerr *url.Error
	if errors.As(err, &uerr) {
		return uerr.Err
	}
	return err
}

type redactedError struct {
	msg string
	err error
}

func (e redactedError) Error() string { return e.msg }
func (e redactedError) Unwrap() error { return e.err }

func redactErr(err error, url string, header http.Header) error {
	secrets := append(redact.URLSecrets(url), redact.HeaderSecrets(header)...)
	return redactedError{msg: redact.Secrets(err.Error(), secrets...), err: err}
}

// excerpt is the start of the error body for a GET of url with header. The
// credentials it may quote are redacted: the URL's query and user info,
// every request header value, and the credential after an auth scheme such
// as "Bearer". The whole body is redacted before it is cut, so no secret
// shows in part across the cut.
func excerpt(body []byte, url string, header http.Header) string {
	secrets := append(redact.URLSecrets(url), redact.HeaderSecrets(header)...)
	s := redact.Secrets(strings.TrimSpace(string(body)), secrets...)
	return strings.TrimSpace(s[:min(len(s), 200)])
}

// maxRateLimitWait bounds how long an upstream can put off the next poll. Quota
// windows run up to a day, and asking once a day costs one request, while a
// reset time in the wrong unit would silence the watch for good.
const maxRateLimitWait = 24 * time.Hour

// rateLimit reads Retry-After and the X-RateLimit-* convention on 403 and
// 429. A 429, or a 403 whose body speaks of a rate limit, with neither is
// still a rate limit, with no time given.
func (f *Fetcher) rateLimit(resp *http.Response, body []byte) (time.Time, bool) {
	if resp.StatusCode != http.StatusTooManyRequests && resp.StatusCode != http.StatusForbidden {
		return time.Time{}, false
	}
	latest := f.Now().Add(maxRateLimitWait)
	if s := resp.Header.Get("Retry-After"); s != "" {
		if secs, err := strconv.Atoi(s); err == nil {
			secs = max(0, min(secs, int(maxRateLimitWait/time.Second)))
			return f.Now().Add(time.Duration(secs) * time.Second), true
		}
		if at, err := http.ParseTime(s); err == nil {
			if at.After(latest) {
				at = latest
			}
			return at, true
		}
	}
	if resp.Header.Get("X-RateLimit-Remaining") == "0" {
		if reset, err := strconv.ParseInt(resp.Header.Get("X-RateLimit-Reset"), 10, 64); err == nil {
			return time.Unix(max(0, min(reset, latest.Unix())), 0), true
		}
	}
	limited := resp.StatusCode == http.StatusTooManyRequests || bytes.Contains(bytes.ToLower(body), []byte("rate limit"))
	return time.Time{}, limited
}

// GetPages fetches every page of a list endpoint by page number, each page
// conditional on its own validators, and returns the items in order. key
// names the array in an object page, such as "check_runs", and "" means the
// page is the array. A full page always means another page is fetched, so a
// new item on a later page is never hidden behind a 304 on an earlier one.
// fresh is true if any page changed.
func (f *Fetcher) GetPages(ctx context.Context, cache *Cache, url string, header http.Header, perPage int, key string) (items []any, fresh bool, err error) {
	for page := 1; ; page++ {
		batch, pageFresh, err := f.getPage(ctx, cache, url, header, perPage, page, key)
		if err != nil {
			return nil, false, err
		}
		items = append(items, batch...)
		fresh = fresh || pageFresh
		if len(batch) < perPage {
			return items, fresh, nil
		}
	}
}

func (f *Fetcher) getPage(ctx context.Context, cache *Cache, url string, header http.Header, perPage, page int, key string) (batch []any, fresh bool, err error) {
	body, fresh, err := f.Get(ctx, cache, pageURL(url, perPage, page), header)
	if err != nil {
		return nil, false, err
	}
	var doc any
	if err := transition.Decode(body, &doc); err != nil {
		return nil, false, fmt.Errorf("GET %s: %w", redact.URL(url), err)
	}
	list, _ := transition.Lookup(doc, key)
	batch, ok := list.([]any)
	if !ok {
		return nil, false, fmt.Errorf("GET %s: page %d has no list %q", redact.URL(url), page, key)
	}
	return batch, fresh, nil
}

func pageURL(url string, perPage, page int) string {
	sep := "?"
	if strings.Contains(url, "?") {
		sep = "&"
	}
	return fmt.Sprintf("%s%sper_page=%d&page=%d", url, sep, perPage, page)
}
