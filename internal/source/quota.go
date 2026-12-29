package source

import (
	"context"
	"maps"
	"math"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
)

// GitHub's documented secondary rate limits: 100 concurrent requests, shared by
// REST and GraphQL, and 900 points a minute for REST, of which a GET costs one.
// https://docs.github.com/en/rest/using-the-rest-api/rate-limits-for-the-rest-api#about-secondary-rate-limits
const (
	maxConcurrent   = 100
	pointsPerMinute = 900
)

// RateLimitStatus is a snapshot of the shared GitHub REST rate-limit state. Of
// the windows that have yet to reset, it describes the one with the least left.
type RateLimitStatus struct {
	Paused    bool
	Until     time.Time // non-zero only when Paused is true
	Observed  bool      // true while a window GitHub reported has yet to reset
	Limit     int
	Remaining int
	HasUsed   bool // true when Used was observed or derived from Limit - Remaining
	Used      int
	ResetAt   time.Time
	UpdatedAt time.Time
}

// quota is the budget every GitHub poll shares: requests in flight, points a
// minute, observed primary quota headers, and the pause GitHub last asked for.
// The zero quota is ready to use.
type quota struct {
	init  sync.Once
	slots chan struct{}

	mu              sync.Mutex
	sent            []time.Time // when each of the last points requests went out, a ring
	oldest          int
	cooldown        time.Time
	strikes         int
	pausedAnnounced bool
	announcedUntil  time.Time

	// GitHub counts some core endpoints separately, each in an hourly window of
	// its own, and names them all "core". Only the reset time tells them apart.
	windows   map[int64]window // by reset time in Unix seconds
	updatedAt time.Time
}

// window is the tightest count seen of one primary quota window.
type window struct {
	limit     int
	remaining int
	hasUsed   bool
	used      int
}

// acquire waits for a slot and then to spend a point. The caller releases the
// slot once it has read the response.
func (q *quota) acquire(ctx context.Context, points int, now func() time.Time) (release func(), err error) {
	q.init.Do(func() { q.slots = make(chan struct{}, maxConcurrent) })
	select {
	case q.slots <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	release = func() { <-q.slots }
	if err := q.spend(ctx, points, now); err != nil {
		release()
		return nil, err
	}
	return release, nil
}

// spend waits for the minute's budget to allow one more request. During a pause
// it returns a RateLimitError at once.
func (q *quota) spend(ctx context.Context, points int, now func() time.Time) error {
	if until, paused := q.paused(now()); paused {
		return &RateLimitError{Until: until}
	}
	if wait := q.reserve(points); wait > 0 {
		timer := time.NewTimer(wait)
		defer timer.Stop()
		select {
		case <-timer.C:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	// GitHub may have asked for a pause while this request waited.
	if until, paused := q.paused(now()); paused {
		return &RateLimitError{Until: until}
	}
	return nil
}

// reserve books the next request and returns how long to wait before sending
// it, so no minute holds more than points requests.
func (q *quota) reserve(points int) time.Duration {
	q.mu.Lock()
	defer q.mu.Unlock()
	now := time.Now() // Real time passes between requests, whatever clock the caller has.
	at := now
	if len(q.sent) < points {
		q.sent = append(q.sent, at)
		return 0
	}
	if free := q.sent[q.oldest].Add(time.Minute); free.After(at) {
		at = free
	}
	q.sent[q.oldest] = at
	q.oldest = (q.oldest + 1) % len(q.sent)
	return at.Sub(now)
}

func (q *quota) paused(now time.Time) (time.Time, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.cooldown, now.Before(q.cooldown)
}

func (q *quota) status(now time.Time) RateLimitStatus {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.statusLocked(now)
}

func (q *quota) statusLocked(now time.Time) RateLimitStatus {
	paused := now.Before(q.cooldown)
	st := RateLimitStatus{Paused: paused, UpdatedAt: q.updatedAt}
	for unix, w := range q.windows {
		reset := time.Unix(unix, 0).UTC()
		if !now.Before(reset) {
			continue
		}
		// Of two equally tight windows, the later reset is the one to wait for.
		if !st.Observed || w.remaining < st.Remaining || (w.remaining == st.Remaining && reset.After(st.ResetAt)) {
			st.Observed, st.ResetAt = true, reset
			st.Limit, st.Remaining, st.HasUsed, st.Used = w.limit, w.remaining, w.hasUsed, w.used
		}
	}
	if paused {
		st.Until = q.cooldown
	}
	return st
}

// isCoreResource reports whether h belongs to GitHub's core REST rate-limit
// bucket (X-RateLimit-Resource absent or "core"). Non-core resources such as
// "search" or "graphql" have separate limits and must not update or pause core.
func isCoreResource(h http.Header) bool {
	if h == nil {
		return true
	}
	res := strings.TrimSpace(h.Get("X-RateLimit-Resource"))
	return res == "" || strings.EqualFold(res, "core")
}

// observeHeadersLocked records the window that the X-RateLimit-* headers of a
// core REST response describe and forgets those that have reset. It returns the
// reset time and whether nothing remains until then.
func (q *quota) observeHeadersLocked(h http.Header, now time.Time) (time.Time, bool) {
	if h == nil || !isCoreResource(h) {
		return time.Time{}, false
	}
	remaining, err := strconv.Atoi(h.Get("X-RateLimit-Remaining"))
	if err != nil || remaining < 0 {
		return time.Time{}, false
	}
	unix, err := strconv.ParseInt(h.Get("X-RateLimit-Reset"), 10, 64)
	if err != nil || unix < 0 || unix > maxUnix {
		return time.Time{}, false
	}

	maps.DeleteFunc(q.windows, func(unix int64, _ window) bool { return unix <= now.Unix() })
	if unix > now.Unix() {
		// Responses can finish out of order or omit headers, so each count only
		// tightens and what is known of the window stays.
		w, seen := q.windows[unix]
		if !seen || remaining < w.remaining {
			w.remaining = remaining
		}
		if v, err := strconv.Atoi(h.Get("X-RateLimit-Limit")); err == nil && v > 0 {
			w.limit = v
		}
		if v, err := strconv.Atoi(h.Get("X-RateLimit-Used")); err == nil && v >= 0 {
			w.used, w.hasUsed = max(w.used, v), true
		}
		// The response with the least remaining may not be the one that said used.
		if w.limit > 0 {
			w.used, w.hasUsed = max(w.used, w.limit-w.remaining), true
		}
		if q.windows == nil {
			q.windows = make(map[int64]window)
		}
		q.windows[unix] = w
	}
	q.updatedAt = now
	return time.Unix(unix, 0).UTC(), remaining == 0
}

// observe records primary rate-limit headers from h and pauses once a response
// says it spent the last of the primary quota, rather than have the next
// request refused. It reports whether the pause state transitioned.
func (q *quota) observe(h http.Header, now time.Time) (RateLimitStatus, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if reset, spent := q.observeHeadersLocked(h, now); spent && reset.After(q.cooldown) {
		q.cooldown = reset
	}
	if now.Before(q.cooldown) && (!q.pausedAnnounced || q.cooldown.After(q.announcedUntil)) {
		q.pausedAnnounced = true
		q.announcedUntil = q.cooldown
		return q.statusLocked(now), true
	}
	return RateLimitStatus{}, false
}

// limit pauses every watch until GitHub's rate limit lifts. Without a time
// from GitHub, its docs say to wait at least a minute and back off
// exponentially. Concurrent hits during an active cooldown share one strike.
// It also reports whether this call entered or extended the pause.
func (q *quota) limit(rl *RateLimitError, now time.Time) (*RateLimitError, RateLimitStatus, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if !isCoreResource(rl.Header) {
		return rl, RateLimitStatus{}, false
	}
	q.observeHeadersLocked(rl.Header, now)
	until := rl.Until
	if until.IsZero() {
		if now.Before(q.cooldown) {
			return &RateLimitError{Until: q.cooldown}, RateLimitStatus{}, false
		}
		q.strikes++
		until = now.Add(backoff(q.strikes))
	}
	if until.After(q.cooldown) {
		q.cooldown = until
	}
	if now.Before(q.cooldown) && (!q.pausedAnnounced || q.cooldown.After(q.announcedUntil)) {
		q.pausedAnnounced = true
		q.announcedUntil = q.cooldown
		if q.updatedAt.IsZero() || now.After(q.updatedAt) {
			q.updatedAt = now
		}
		return &RateLimitError{Until: q.cooldown}, q.statusLocked(now), true
	}
	return &RateLimitError{Until: q.cooldown}, RateLimitStatus{}, false
}

// backoff is a minute, doubled for each strike after the first, up to the
// longest time.Duration.
func backoff(strikes int) time.Duration {
	if shift := strikes - 1; time.Minute <= math.MaxInt64>>shift {
		return time.Minute << shift
	}
	return math.MaxInt64
}

// succeeded ends the run of strikes, unless the poll that succeeded only
// finished during a pause another one met. It reports whether a previously
// announced pause has now lifted.
func (q *quota) succeeded(now time.Time) (RateLimitStatus, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if !now.Before(q.cooldown) {
		q.strikes = 0
		if q.pausedAnnounced {
			q.pausedAnnounced = false
			q.announcedUntil = time.Time{}
			return q.statusLocked(now), true
		}
	}
	return RateLimitStatus{}, false
}
