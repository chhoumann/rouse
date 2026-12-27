// Package source turns the outside world into observations: conditional HTTP
// polls (http.json, GitHub) and inbound webhook routes.
package source

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/chhoumann/rouse/internal/diagnostic"
	"github.com/chhoumann/rouse/internal/redact"
)

// Cache holds one subject's ephemeral HTTP conditional-GET validators and
// bodies by URL. A poll works on the cache Next returns (safe for concurrent
// requests within that poll). Once the poll's result is committed, the caller
// keeps that cache with Seal. After a failed poll it keeps what the poll did
// read with Keep, so a poll too long for one rate-limit window goes on where it
// stopped, and still reports every change it had read.
type Cache struct {
	mu            sync.Mutex
	prev, entries map[string]entry
	// What Keep leaves out of prev: the pages of lists read anew, and, once the
	// poll knows which lists it still has to read, all but theirs.
	anew    map[string]bool
	pending map[string]bool // nil while unknown
}

type entry struct {
	etag, lastModified string
	link               string // the Link header, which a 304 may leave out
	body               []byte
	missing            int // the status of an answer a poll goes on without, 404 or 403, or 0
	// unreported marks a response whose poll has not been committed. It stays
	// fresh, also when the next poll gets a 304 for it.
	unreported bool
	// version is what the resource was known to be at when it was read, or "".
	// It answers for that version without a request.
	version string
	list    string // the list this is a page of, or ""
	dropped bool   // the response was no good, so the next poll asks anew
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
// head commit the PR has moved past, and entries without conditional
// validators (which cannot answer 304 on a future poll), and marks the rest as
// reported.
func (c *Cache) Seal() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.prev = nil
	for url, e := range c.entries {
		if e.missing == 0 && e.etag == "" && e.lastModified == "" {
			delete(c.entries, url)
			continue
		}
		e.unreported = false
		c.entries[url] = e
	}
}

// Keep returns what a failed poll leaves the next one: all it read, and the
// entries before it that it did not get to but another poll still would.
func (c *Cache) Keep() *Cache {
	c.mu.Lock()
	defer c.mu.Unlock()
	entries := make(map[string]entry, len(c.prev)+len(c.entries))
	for url, e := range c.prev {
		if !c.anew[e.list] && (c.pending == nil || c.pending[e.list]) {
			entries[url] = e
		}
	}
	maps.Copy(entries, c.entries)
	maps.DeleteFunc(entries, func(_ string, e entry) bool { return e.dropped })
	return &Cache{entries: entries}
}

// expect says that from here on the poll reads only the given lists.
func (c *Cache) expect(lists []string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.pending = set(lists)
}

// readAnew says the pages after this one are not the ones the last poll knew.
func (c *Cache) readAnew(list string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.anew == nil {
		c.anew = map[string]bool{}
	}
	c.anew[list] = true
}

// drop forgets the response for url, so the next request for it is not
// conditional.
func (c *Cache) drop(url string) { c.store(url, entry{dropped: true}) }

func (c *Cache) load(url string) (entry, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if e, ok := c.entries[url]; ok {
		return e, !e.dropped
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
// Until means it gave no time. Header carries the response headers when the
// limit came from an HTTP response.
type RateLimitError struct {
	Until  time.Time
	Header http.Header
}

func (e *RateLimitError) Error() string {
	if e.Until.IsZero() {
		return "rate limited"
	}
	return "rate limited until " + e.Until.Format(time.RFC3339)
}

type StatusError struct {
	URL    string
	Code   int
	Body   string
	Header http.Header
}

func (e *StatusError) Error() string {
	return fmt.Sprintf("GET %s: %d %s", e.URL, e.Code, e.Body)
}

type Fetcher struct {
	Client *http.Client
	Now    func() time.Time
	// MaxBody bounds a response's body in bytes. 0 means no limit.
	MaxBody int64
}

// NewFetcher returns a Fetcher whose client follows redirects only within
// one origin, so a redirect never carries request headers to another host. The
// caller's context bounds each request: see WithRequestTimeout.
func NewFetcher(now func() time.Time) *Fetcher {
	return &Fetcher{Now: now, Client: &http.Client{CheckRedirect: checkRedirect}}
}

// checkRedirect refuses a redirect to another origin, and one back to a URL
// this request already visited. A longer chain ends with the request's context.
// Each hop is a request of its own, so it takes its turn as one.
func checkRedirect(req *http.Request, via []*http.Request) error {
	if !sameOrigin(req.URL, via[0].URL) {
		return fmt.Errorf("refusing a redirect to another origin: %s", redact.URL(req.URL.String()))
	}
	next := withoutFragment(req.URL)
	for _, r := range via {
		if withoutFragment(r.URL) == next {
			return fmt.Errorf("refusing a redirect loop back to %s", redact.URL(next))
		}
	}
	if hop, ok := req.Context().Value(hopKey{}).(func(http.Header) error); ok {
		return hop(req.Response.Header)
	}
	return nil
}

// hopKey holds what to call with the header of each redirect before following it.
type hopKey struct{}

func sameOrigin(a, b *url.URL) bool { return a.Scheme == b.Scheme && a.Host == b.Host }

// withoutFragment is the URL as a server sees it.
func withoutFragment(u *url.URL) string {
	c := *u
	c.Fragment, c.RawFragment = "", ""
	return c.String()
}

type requestTimeoutKey struct{}

// WithRequestTimeout bounds each request made under ctx to d, redirects and
// body included. It is not a deadline for ctx itself, so a poll of many
// requests that waits its turn under a shared rate limit still finishes.
func WithRequestTimeout(ctx context.Context, d time.Duration) context.Context {
	return context.WithValue(ctx, requestTimeoutKey{}, d)
}

// requestClock ends a request's context once its timeout has run out.
type requestClock struct {
	timer *time.Timer // nil without a timeout
	left  time.Duration
	since time.Time
}

func startRequest(ctx context.Context) (context.Context, *requestClock, context.CancelFunc) {
	ctx, cancel := context.WithCancelCause(ctx)
	c := &requestClock{since: time.Now()}
	if d, ok := ctx.Value(requestTimeoutKey{}).(time.Duration); ok {
		c.left = d
		c.timer = time.AfterFunc(d, func() { cancel(context.DeadlineExceeded) })
	}
	return ctx, c, func() {
		if c.timer != nil {
			c.timer.Stop()
		}
		cancel(nil)
	}
}

// without runs fn off the clock, for a wait the server has no part in.
func (c *requestClock) without(fn func() error) error {
	if c.timer != nil && c.timer.Stop() {
		c.left -= time.Since(c.since)
		defer func() {
			c.since = time.Now()
			c.timer.Reset(c.left)
		}()
	}
	return fn()
}

// response is what a GET read. fresh means no committed poll has reported it.
type response struct {
	body        []byte
	fresh       bool
	notModified bool // the server answered 304
	link        string
	header      http.Header
}

// Get fetches url, sending the cached validators. fresh is false on 304 Not
// Modified, unless no committed poll has reported the cached body, which body then
// is. Errors name url without its
// credentials and never quote a credential the request sent.
func (f *Fetcher) Get(ctx context.Context, cache *Cache, url string, header http.Header) (body []byte, fresh bool, err error) {
	resp, err := f.fetch(ctx, cache, url, header, nil)
	return resp.body, resp.fresh, err
}

// fetch is Get. It calls hop, unless nil, before it follows each redirect, with
// that redirect's header. The request's timeout does not run during hop.
func (f *Fetcher) fetch(ctx context.Context, cache *Cache, url string, header http.Header, hop func(http.Header) error) (response, error) {
	ctx, clock, cancel := startRequest(ctx)
	defer cancel()
	if hop != nil {
		ctx = context.WithValue(ctx, hopKey{}, func(h http.Header) error {
			return clock.without(func() error { return hop(h) })
		})
	}
	shown := redact.URL(url)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return response{}, fmt.Errorf("GET %s: bad request", shown)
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
		if ctx.Err() != nil {
			err = context.Cause(ctx)
		}
		return response{}, fmt.Errorf("GET %s: %w", shown, redactErr(unwrapURL(err), url, header))
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusNotModified && cached && prev.missing == 0 {
		prev.etag = cmp.Or(resp.Header.Get("ETag"), prev.etag)
		prev.lastModified = cmp.Or(resp.Header.Get("Last-Modified"), prev.lastModified)
		prev.link = cmp.Or(strings.Join(resp.Header.Values("Link"), ", "), prev.link)
		cache.store(url, prev)
		return response{body: prev.body, fresh: prev.unreported, notModified: true, link: prev.link, header: resp.Header}, nil
	}
	body, err := readBody(resp.Body, f.MaxBody)
	if tooLarge, ok := errors.AsType[*http.MaxBytesError](err); ok {
		return response{}, fmt.Errorf("GET %s: body exceeds %d bytes", shown, tooLarge.Limit)
	}
	if err != nil {
		if ctx.Err() != nil {
			err = context.Cause(ctx)
		}
		return response{}, fmt.Errorf("GET %s: %w", shown, redactErr(err, url, header))
	}
	if until, limited := f.rateLimit(resp, body); limited {
		return response{}, &RateLimitError{Until: until, Header: resp.Header.Clone()}
	}
	if resp.StatusCode/100 != 2 {
		return response{}, &StatusError{URL: shown, Code: resp.StatusCode, Body: excerpt(body, url, header), Header: resp.Header.Clone()}
	}
	link := strings.Join(resp.Header.Values("Link"), ", ")
	cache.store(url, entry{etag: resp.Header.Get("ETag"), lastModified: resp.Header.Get("Last-Modified"), link: link, body: body, unreported: true})
	return response{body: body, fresh: true, link: link, header: resp.Header}, nil
}

// readBody reads a whole body of at most limit bytes, or of any size if limit is 0.
func readBody(r io.Reader, limit int64) ([]byte, error) {
	if limit > 0 {
		r = http.MaxBytesReader(nil, io.NopCloser(r), limit)
	}
	return io.ReadAll(r)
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
	return diagnostic.Truncate(s)
}

// maxUnix is the last second of the year 9999, the last a JSON timestamp or an
// HTTP date can carry. A time past it is no time, such as a reset in
// milliseconds, which would silence the watch for millennia.
const maxUnix = 253402300799

// rateLimit reads Retry-After (RFC 9110) and the X-RateLimit-* convention on
// 403 and 429, and waits as long as they say. A 429, or a 403 whose body
// speaks of a rate limit, with no valid time is still a rate limit, with no
// time given.
func (f *Fetcher) rateLimit(resp *http.Response, body []byte) (time.Time, bool) {
	if resp.StatusCode != http.StatusTooManyRequests && resp.StatusCode != http.StatusForbidden {
		return time.Time{}, false
	}
	if at, ok := retryAfter(resp.Header.Get("Retry-After"), f.Now()); ok {
		return at, true
	}
	if at, ok := quotaReset(resp.Header); ok {
		return at, true
	}
	limited := resp.StatusCode == http.StatusTooManyRequests || resp.Header.Get("X-RateLimit-Remaining") == "0" ||
		bytes.Contains(bytes.ToLower(body), []byte("rate limit"))
	return time.Time{}, limited
}

// retryAfter parses a Retry-After value: seconds from now, or an HTTP date.
func retryAfter(s string, now time.Time) (time.Time, bool) {
	if secs, err := strconv.ParseUint(s, 10, 63); err == nil {
		if int64(secs) > maxUnix-now.Unix() {
			return time.Time{}, false
		}
		// A time.Duration holds only 292 years.
		return time.Unix(now.Unix()+int64(secs), int64(now.Nanosecond())).UTC(), true
	}
	at, err := http.ParseTime(s)
	return at, err == nil
}

// quotaReset is when a spent X-RateLimit-* quota renews.
func quotaReset(h http.Header) (time.Time, bool) {
	if h.Get("X-RateLimit-Remaining") != "0" {
		return time.Time{}, false
	}
	reset, err := strconv.ParseInt(h.Get("X-RateLimit-Reset"), 10, 64)
	if err != nil || reset < 0 || reset > maxUnix {
		return time.Time{}, false
	}
	return time.Unix(reset, 0).UTC(), true
}

// nextLink is the target of the rel="next" link in a Link header (RFC 8288),
// resolved against base, or nil without one.
func nextLink(link string, base *url.URL) (*url.URL, error) {
	for link != "" {
		_, rest, ok := strings.Cut(link, "<")
		if !ok {
			return nil, nil
		}
		target, rest, ok := strings.Cut(rest, ">")
		if !ok {
			return nil, nil
		}
		var params []string
		params, link = linkParams(rest)
		for _, param := range params {
			name, value, _ := strings.Cut(param, "=")
			if !strings.EqualFold(strings.TrimSpace(name), "rel") {
				continue
			}
			// rel holds one or more relation types.
			rels := strings.Fields(strings.Trim(strings.TrimSpace(value), `"`))
			if slices.ContainsFunc(rels, func(rel string) bool { return strings.EqualFold(rel, "next") }) {
				u, err := base.Parse(target)
				if err != nil {
					return nil, errors.New("the next link is no URL") // It may hold credentials.
				}
				return u, nil
			}
			break // Only the first rel of a link counts.
		}
	}
	return nil, nil
}

// linkParams splits off the parameters of the first link in s. A comma or a
// semicolon inside a quoted value separates nothing.
func linkParams(s string) (params []string, rest string) {
	start, quoted := 0, false
	for i := 0; i < len(s); i++ {
		switch c := s[i]; {
		case quoted && c == '\\':
			i++
		case c == '"':
			quoted = !quoted
		case !quoted && (c == ';' || c == ','):
			params = append(params, s[start:i])
			start = i + 1
			if c == ',' {
				return params, s[start:]
			}
		}
	}
	return append(params, s[start:]), ""
}
