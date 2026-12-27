// Package outbox delivers queued wakes to targets: in order for each stream and
// target, at the same time across streams, with retries and coalescing.
package outbox

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math"
	"math/rand/v2"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/chhoumann/rouse/internal/diagnostic"
	"github.com/chhoumann/rouse/internal/store"
	"github.com/chhoumann/rouse/internal/target"
	"github.com/chhoumann/rouse/internal/trace"
	"github.com/chhoumann/rouse/internal/transition"
)

// Worker drains the outbox. Run one per database.
type Worker struct {
	Store   *store.Store
	Targets map[string]*target.Target
	// Inline applies to inline webhooks, which have no target to configure it.
	Inline target.Delivery
	// CheckInline, when set, vets an inline webhook's URL before each delivery,
	// given the origin of the watch that queued it.
	CheckInline func(watchOrigin, url string) error
	// Drop, when set, is offered a claim whose recipient is gone. It reports
	// whether it settled the claim as dropped. If not, the wakes are dead.
	Drop func(ctx context.Context, claim *store.Claim, errMsg string) (bool, error)
	Now  func() time.Time
	// BackoffBase and BackoffMax are for targets that do not set their own. Zero
	// means DefaultBackoffBase and DefaultBackoffMax.
	BackoffBase, BackoffMax time.Duration
	Log                     *slog.Logger
	// Spans logs the queue wait and delivery of each wake. Nil drops them.
	Spans *trace.Logger

	mu        sync.Mutex
	wakeCh    map[string]chan struct{}
	unknownCh chan struct{}
}

const (
	DefaultBackoffBase = time.Second
	DefaultBackoffMax  = 5 * time.Minute
)

func (w *Worker) now() time.Time {
	if w.Now != nil {
		return w.Now()
	}
	return time.Now()
}

func (w *Worker) log() *slog.Logger {
	if w.Log != nil {
		return w.Log
	}
	return slog.Default()
}

func (w *Worker) targetNames() []string {
	return append(slices.Sorted(maps.Keys(w.Targets)), target.InlineWebhookName)
}

func (w *Worker) initChansLocked() {
	if w.wakeCh == nil {
		w.wakeCh = make(map[string]chan struct{}, len(w.Targets)+1)
	}
	for name := range w.Targets {
		if w.wakeCh[name] == nil {
			w.wakeCh[name] = make(chan struct{}, 1)
		}
	}
	if w.wakeCh[target.InlineWebhookName] == nil {
		w.wakeCh[target.InlineWebhookName] = make(chan struct{}, 1)
	}
	if w.unknownCh == nil {
		w.unknownCh = make(chan struct{}, 1)
	}
}

// Notify wakes every target worker without blocking.
func (w *Worker) Notify() {
	w.mu.Lock()
	w.initChansLocked()
	for _, ch := range w.wakeCh {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
	select {
	case w.unknownCh <- struct{}{}:
	default:
	}
	w.mu.Unlock()
}

func (w *Worker) Run(ctx context.Context) {
	names := w.targetNames()

	w.mu.Lock()
	w.initChansLocked()
	chans := make(map[string]chan struct{}, len(names))
	for _, name := range names {
		chans[name] = w.wakeCh[name]
	}
	unknownCh := w.unknownCh
	w.mu.Unlock()

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		w.reapUnknownLoop(ctx, names, unknownCh)
	}()

	for _, name := range names {
		wg.Add(1)
		go func() {
			defer wg.Done()
			w.runTarget(ctx, name, chans[name])
		}()
	}
	wg.Wait()
}

func (w *Worker) reapUnknownLoop(ctx context.Context, known []string, wake <-chan struct{}) {
	failures := 0
	for {
		now := w.now()
		var retry <-chan time.Time
		if dead, err := w.Store.FailUnknownTargets(ctx, known, now); err != nil && ctx.Err() == nil {
			w.log().Error("outbox fail unknown targets", "err", err)
			failures++
			retry = time.After(w.backoff(target.Delivery{}, failures))
		} else {
			failures = 0
			if len(dead) > 0 {
				w.log().Warn("dead-lettered rows for unknown targets", "count", len(dead))
			}
			for _, r := range dead {
				w.logQueued(r, now, outcomeDead)
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-wake:
		case <-retry:
		}
	}
}

// delivery is the policy of a target, or of inline webhooks.
func (w *Worker) delivery(targetName string) target.Delivery {
	if t := w.Targets[targetName]; t != nil {
		return t.Delivery
	}
	return w.Inline
}

// runTarget starts a delivery for every stream with a wake due for the target,
// up to its concurrency. The store hands out no second claim for a stream before
// the first is recorded, so each stream stays in order.
func (w *Worker) runTarget(ctx context.Context, name string, wake <-chan struct{}) {
	limit := w.delivery(name).Concurrency
	var deliveries sync.WaitGroup
	defer deliveries.Wait()
	var inFlight atomic.Int64
	// One signal stands for any number of deliveries that finished since the last,
	// so that none of them waits for this loop, which may be busy claiming.
	done := make(chan struct{}, 1)
	failures := 0
	for ctx.Err() == nil {
		var due <-chan time.Time
		if limit == 0 || inFlight.Load() < int64(limit) {
			claim, wait, err := w.next(ctx, name)
			if err != nil && ctx.Err() == nil {
				w.log().Error("outbox", "target", name, "err", err)
				failures++
				wait = w.backoff(target.Delivery{}, failures)
			} else {
				failures = 0
			}
			if claim != nil {
				inFlight.Add(1)
				deliveries.Go(func() {
					if err := w.deliver(ctx, claim); err != nil && ctx.Err() == nil {
						w.log().Error("outbox", "target", name, "err", err)
					}
					inFlight.Add(-1)
					select {
					case done <- struct{}{}:
					default:
					}
				})
				continue
			}
			if wait >= 0 {
				due = time.After(wait)
			}
		}
		select {
		case <-ctx.Done():
		case <-wake:
		case <-done:
		case <-due:
		}
	}
}

// next claims a wake that is due for the target. Without one, wait is how long
// until one is, or negative if only a new wake or a finished delivery can bring it.
func (w *Worker) next(ctx context.Context, name string) (claim *store.Claim, wait time.Duration, err error) {
	if claim, err = w.claim(ctx, name); err != nil || claim != nil {
		return claim, 0, err
	}
	at, ok, err := w.Store.NextAttemptAt(ctx, name)
	if err != nil || !ok {
		return nil, -1, err
	}
	return nil, max(at.Sub(w.now()), 0), nil
}

func (w *Worker) claim(ctx context.Context, name string) (*store.Claim, error) {
	t := w.Targets[name]
	if t == nil && name != target.InlineWebhookName {
		return nil, nil
	}
	return w.Store.Claim(ctx, name, w.now(), t != nil && t.Coalesce)
}

// What became of a hop, beyond the ok or error of its status.
const (
	outcomeCoalesced = "coalesced" // delivered as part of a newer wake
	outcomeDead      = "dead"
	outcomeDropped   = "dropped" // the recipient is gone, and the watch with it
	outcomeRetry     = "retry"
	outcomeReleased  = "released" // cut short by a shutdown
)

// logQueued logs the wait of r from its commit to start, all earlier attempts
// included, and returns the span.
func (w *Worker) logQueued(r store.OutboxRow, start time.Time, outcome string) trace.Context {
	parent := r.Trace.OrNew()
	span := parent.Child()
	w.Spans.Log(trace.Span{
		Context: span, Parent: parent.SpanID, Op: trace.OpQueue, Failed: outcome == outcomeDead,
		Duration: start.Sub(r.CreatedAt), Outcome: outcome,
	})
	return span
}

// DeliverOne claims and delivers one group of rows for targetName. It reports
// whether anything was claimed.
func (w *Worker) DeliverOne(ctx context.Context, targetName string) (bool, error) {
	claim, err := w.claim(ctx, targetName)
	if err != nil || claim == nil {
		return false, err
	}
	return true, w.deliver(ctx, claim)
}

// send makes one attempt at the wake env, which last is the newest row of.
func (w *Worker) send(ctx context.Context, last store.OutboxRow, env target.Envelope) error {
	t := w.Targets[last.Target]
	if t != nil && len(last.Webhook) == 0 {
		return t.Deliver(ctx, env)
	}
	if len(last.Webhook) == 0 {
		return errors.New("inline webhook row missing webhook spec")
	}
	var spec target.WebhookSpec
	if err := json.Unmarshal(last.Webhook, &spec); err != nil {
		return err
	}
	if t != nil {
		return t.DeliverWithSpec(ctx, spec, env)
	}
	if w.CheckInline != nil {
		if err := w.CheckInline(last.WatchOrigin, spec.URL); err != nil {
			return err
		}
	}
	ctx, cancel := w.Inline.WithTimeout(ctx)
	defer cancel()
	return target.DeliverWebhook(ctx, spec, env)
}

// deliver makes one attempt at a claim and records what came of it.
func (w *Worker) deliver(ctx context.Context, claim *store.Claim) error {
	policy := w.delivery(claim.Target)
	claimed, started := w.now(), time.Now()
	earlier, last := claim.Rows[:len(claim.Rows)-1], claim.Rows[len(claim.Rows)-1]
	// The delivery belongs to the trace of the wake it carries, the newest.
	queued := w.logQueued(last, claimed, "")
	span := trace.Span{Context: queued.Child(), Parent: queued.SpanID, Op: trace.OpDeliver}
	env, err := envelope(claim.Rows)
	hop := &target.Hop{Trace: span.Context}
	if err == nil {
		err = w.send(target.WithHop(ctx, hop), last, env)
	}
	permanent, isPermanent := errors.AsType[*target.PermanentError](err)
	// A row coalesced into a retrying backlog must not reset its backoff.
	attempts := 0
	for _, r := range claim.Rows {
		attempts = max(attempts, r.Attempts)
	}
	maxAttempts := cmp.Or(policy.MaxAttempts, math.MaxInt)
	if isPermanent {
		maxAttempts = 0 // Every row has used up its attempts.
	}
	var retryAt, queuedBefore time.Time
	if err != nil {
		retryAt = w.retryAt(policy, attempts, hop.RetryAfter)
		if policy.RetryDeadline > 0 {
			queuedBefore = ceilMS(retryAt.Add(-policy.RetryDeadline))
		}
	}
	dies := func(r store.OutboxRow) bool { return r.Attempts >= maxAttempts || r.CreatedAt.Before(queuedBefore) }
	span.Duration, span.HTTPStatus = time.Since(started), hop.HTTPStatus
	msg, dropped := "", false
	if err != nil {
		msg = diagnostic.Truncate(err.Error())
	}
	if isPermanent && permanent.Unwatch && w.Drop != nil && ctx.Err() == nil {
		// It fails only if a shutdown interrupts it, which releases the claim.
		w.record(ctx, func(ctx context.Context) (err error) {
			dropped, err = w.Drop(ctx, claim, msg)
			return err
		})
	}
	span.Failed = err != nil && !dropped
	switch {
	case err == nil:
	case dropped:
		span.Outcome = outcomeDropped
	case ctx.Err() != nil:
		span.Outcome = outcomeReleased
	case dies(last):
		span.Outcome = outcomeDead
	default:
		span.Outcome = outcomeRetry
	}
	w.Spans.Log(span)
	// The other traces end here. Only a settled row logs, so that a backlog
	// retried many times does not repeat itself in full.
	for _, r := range earlier {
		if err == nil {
			w.logQueued(r, claimed, outcomeCoalesced)
		} else if dropped {
			w.logQueued(r, claimed, outcomeDropped)
		} else if ctx.Err() == nil && dies(r) {
			w.logQueued(r, claimed, outcomeDead)
		}
	}
	if err != nil {
		if ctx.Err() != nil && !dropped {
			return w.record(ctx, func(ctx context.Context) error {
				return w.Store.Release(ctx, claim, w.now())
			})
		}
		level := slog.LevelWarn
		if isPermanent && !dropped {
			level = slog.LevelError
		}
		attrs := []any{"target", claim.Target, "subject", last.Subject, "event", last.EventID, "watch_id", last.WatchID, "attempt", attempts, "permanent", isPermanent}
		if hop.ExitCode != 0 {
			attrs = append(attrs, "exit_code", hop.ExitCode)
		}
		if hop.HTTPStatus != 0 {
			attrs = append(attrs, "http_status", hop.HTTPStatus)
		}
		w.log().Log(ctx, level, "delivery failed", append(attrs, "err", msg)...)
		if dropped {
			return nil
		}
		return w.record(ctx, func(ctx context.Context) error {
			return w.Store.Failed(ctx, claim, retryAt, maxAttempts, queuedBefore, msg)
		})
	}
	w.log().Info("delivered", "target", claim.Target, "subject", last.Subject, "event", last.EventID, "count", len(claim.Rows))
	return w.record(ctx, func(ctx context.Context) error {
		return w.Store.Delivered(ctx, claim, w.now())
	})
}

// record commits the outcome of a claim, also when ctx has ended. Claimed rows
// block their stream until it lands, so a write the database refuses, as on a
// full disk, is retried until shutdown, after which the next start returns the
// rows to pending.
func (w *Worker) record(ctx context.Context, write func(context.Context) error) error {
	for attempt := 1; ; attempt++ {
		err := write(ctx)
		if err == nil || ctx.Err() != nil {
			return err
		}
		w.log().Error("record delivery outcome", "err", err)
		select {
		case <-ctx.Done():
		case <-time.After(w.backoff(target.Delivery{}, attempt)):
		}
	}
}

// retryAt is when to try again after the given number of attempts: once the
// backoff is over, and not before the receiver asked.
func (w *Worker) retryAt(policy target.Delivery, attempts int, after *target.RetryAfter) time.Time {
	now := w.now()
	at := now.Add(w.backoff(policy, attempts))
	if after != nil {
		if asked := after.Time(now); asked.After(at) {
			at = asked
		}
	}
	return ceilMS(at) // Not early.
}

// ceilMS rounds up to the milliseconds the store keeps, which drops the rest.
func ceilMS(t time.Time) time.Time {
	return t.Add(time.Millisecond - 1).Truncate(time.Millisecond)
}

// backoff is the wait after the nth failure: base * 2^(n-1) up to a cap, less up
// to half of it, so that wakes which failed together do not all return together.
func (w *Worker) backoff(policy target.Delivery, attempt int) time.Duration {
	base := cmp.Or(policy.BackoffBase, w.BackoffBase, DefaultBackoffBase)
	limit := cmp.Or(policy.BackoffMax, w.BackoffMax, DefaultBackoffMax)
	if policy.BackoffBase > 0 && policy.BackoffMax == 0 {
		limit = max(limit, base)
	}
	return Backoff(base, limit, attempt)
}

// Backoff is the wait after the nth failure in a row.
func Backoff(base, limit time.Duration, attempt int) time.Duration {
	d := min(base, limit)
	for i := 1; i < attempt && d < limit; i++ {
		if d > limit/2 {
			d = limit
		} else {
			d *= 2
		}
	}
	return d/2 + rand.N(d/2+1)
}

func envelope(rows []store.OutboxRow) (target.Envelope, error) {
	last := rows[len(rows)-1]
	env := target.Envelope{
		EventID: last.EventID, Subject: last.Subject, WatchID: last.WatchID, Ref: last.WatchRef, Route: last.Route,
		Target: last.Target, Args: last.Args, Summary: last.Summary, Count: len(rows),
	}
	if err := transition.Decode(last.Transition, &env.Transition); err != nil {
		return env, err
	}
	for _, r := range rows[:len(rows)-1] {
		var t transition.Transition
		if err := transition.Decode(r.Transition, &t); err != nil {
			return env, err
		}
		env.Coalesced = append(env.Coalesced, target.Earlier{EventID: r.EventID, Kind: t.Kind, Changed: t.Changed, Summary: r.Summary, At: t.At})
	}
	if n := len(env.Coalesced); n > 0 {
		env.Summary = fmt.Sprintf("%s (+%d earlier)", env.Summary, n)
	}
	return env, nil
}
