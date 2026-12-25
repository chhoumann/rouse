package source

import (
	"context"
	"math"
	"net/http"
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

// quota is the budget every GitHub poll shares: requests in flight, points a
// minute, and the pause GitHub last asked for. The zero quota is ready to use.
type quota struct {
	init  sync.Once
	slots chan struct{}

	mu       sync.Mutex
	sent     []time.Time // when each of the last points requests went out, a ring
	oldest   int
	cooldown time.Time
	strikes  int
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

// observe pauses once a response says it spent the last of the primary quota,
// rather than have the next request refused.
func (q *quota) observe(h http.Header) {
	if reset, spent := quotaReset(h); spent {
		q.mu.Lock()
		defer q.mu.Unlock()
		if reset.After(q.cooldown) {
			q.cooldown = reset
		}
	}
}

// limit pauses every watch until GitHub's rate limit lifts. Without a time
// from GitHub, its docs say to wait at least a minute and back off
// exponentially. Concurrent hits during an active cooldown share one strike.
func (q *quota) limit(rl *RateLimitError, now time.Time) *RateLimitError {
	q.mu.Lock()
	defer q.mu.Unlock()
	until := rl.Until
	if until.IsZero() {
		if now.Before(q.cooldown) {
			return &RateLimitError{Until: q.cooldown}
		}
		q.strikes++
		until = now.Add(backoff(q.strikes))
	}
	if until.After(q.cooldown) {
		q.cooldown = until
	}
	return &RateLimitError{Until: q.cooldown}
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
// finished during a pause another one met.
func (q *quota) succeeded(now time.Time) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if !now.Before(q.cooldown) {
		q.strikes = 0
	}
}
