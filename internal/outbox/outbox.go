// Package outbox delivers queued wakes to targets with per-target workers,
// retries and per-subject coalescing.
package outbox

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math/rand/v2"
	"slices"
	"sync"
	"time"

	"github.com/chhoumann/rouse/internal/store"
	"github.com/chhoumann/rouse/internal/target"
	"github.com/chhoumann/rouse/internal/trace"
	"github.com/chhoumann/rouse/internal/transition"
)

// Worker drains the outbox with one goroutine per target. Run one per database.
type Worker struct {
	Store   *store.Store
	Targets map[string]*target.Target
	// CheckInline, when set, vets an inline webhook's URL before each delivery,
	// given the origin of the watch that queued it.
	CheckInline func(watchOrigin, url string) error
	// Unwatch, when set, is called with the watch of a wake whose recipient is
	// gone, once that wake is recorded as dead.
	Unwatch func(ctx context.Context, watchID string)
	Now     func() time.Time
	// Backoff after the nth failure is BackoffBase * 2^(n-1), capped at
	// BackoffMax, with jitter down to half.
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
	for {
		now := w.now()
		if dead, err := w.Store.FailUnknownTargets(ctx, known, now); err != nil && ctx.Err() == nil {
			w.log().Error("outbox fail unknown targets", "err", err)
		} else if len(dead) > 0 {
			w.log().Warn("dead-lettered rows for unknown targets", "count", len(dead))
			for _, r := range dead {
				w.logQueued(r, now, outcomeDead)
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-wake:
		}
	}
}

func (w *Worker) runTarget(ctx context.Context, name string, wake <-chan struct{}) {
	for {
		for {
			delivered, err := w.DeliverOne(ctx, name)
			if err != nil && ctx.Err() == nil {
				w.log().Error("outbox", "target", name, "err", err)
			}
			if !delivered || ctx.Err() != nil {
				break
			}
		}
		if ctx.Err() != nil {
			return
		}
		wait := time.Hour
		if at, ok, err := w.Store.NextAttemptAt(ctx, name); err == nil && ok {
			wait = max(at.Sub(w.now()), 0) + time.Millisecond
		}
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-wake:
		case <-timer.C:
		}
		timer.Stop()
	}
}

// What became of a hop, beyond the ok or error of its status.
const (
	outcomeCoalesced = "coalesced" // delivered as part of a newer wake
	outcomeDead      = "dead"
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
	isInline := targetName == target.InlineWebhookName
	t := w.Targets[targetName]
	if t == nil && !isInline {
		return false, nil
	}
	coalesce := false
	maxAttempts := target.DefaultMaxAttempts
	if t != nil {
		coalesce = t.Coalesce
		maxAttempts = t.MaxAttempts
	}
	claim, err := w.Store.Claim(ctx, targetName, w.now(), coalesce)
	if err != nil || claim == nil {
		return false, err
	}
	claimed, started := w.now(), time.Now()
	earlier, last := claim.Rows[:len(claim.Rows)-1], claim.Rows[len(claim.Rows)-1]
	// The delivery belongs to the trace of the wake it carries, the newest.
	queued := w.logQueued(last, claimed, "")
	span := trace.Span{Context: queued.Child(), Parent: queued.SpanID, Op: trace.OpDeliver}
	env, err := envelope(claim.Rows)
	hop := &target.Hop{Trace: span.Context}
	hopCtx := target.WithHop(ctx, hop)
	if err == nil {
		if isInline {
			if len(last.Webhook) == 0 {
				err = errors.New("inline webhook row missing webhook spec")
			} else {
				var spec target.WebhookSpec
				err = json.Unmarshal(last.Webhook, &spec)
				if err == nil && w.CheckInline != nil {
					err = w.CheckInline(last.WatchOrigin, spec.URL)
				}
				if err == nil {
					err = target.DeliverWebhook(hopCtx, spec, env)
				}
			}
		} else if len(last.Webhook) > 0 {
			var spec target.WebhookSpec
			if err = json.Unmarshal(last.Webhook, &spec); err == nil {
				err = t.DeliverWithSpec(hopCtx, spec, env)
			}
		} else {
			err = t.Deliver(hopCtx, env)
		}
	}
	permanent, isPermanent := errors.AsType[*target.PermanentError](err)
	if isPermanent {
		maxAttempts = 0 // Every row has used up its attempts.
	}
	span.Duration, span.Failed, span.HTTPStatus = time.Since(started), err != nil, hop.HTTPStatus
	switch {
	case err == nil:
	case ctx.Err() != nil:
		span.Outcome = outcomeReleased
	case last.Attempts >= maxAttempts:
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
		} else if ctx.Err() == nil && r.Attempts >= maxAttempts {
			w.logQueued(r, claimed, outcomeDead)
		}
	}
	if err != nil {
		if ctx.Err() != nil {
			return true, w.record(ctx, func(ctx context.Context) error {
				return w.Store.Release(ctx, claim, w.now())
			})
		}
		// A row coalesced into a retrying backlog must not reset its backoff.
		attempts := 0
		for _, r := range claim.Rows {
			attempts = max(attempts, r.Attempts)
		}
		level := slog.LevelWarn
		if isPermanent {
			level = slog.LevelError
		}
		attrs := []any{"target", targetName, "subject", last.Subject, "event", last.EventID, "watch_id", last.WatchID, "attempt", attempts, "permanent", isPermanent}
		if hop.ExitCode != 0 {
			attrs = append(attrs, "exit_code", hop.ExitCode)
		}
		if hop.HTTPStatus != 0 {
			attrs = append(attrs, "http_status", hop.HTTPStatus)
		}
		w.log().Log(ctx, level, "delivery failed", append(attrs, "err", err)...)
		recordErr := w.record(ctx, func(ctx context.Context) error {
			return w.Store.Failed(ctx, claim, w.now().Add(w.backoff(attempts)), maxAttempts, err.Error())
		})
		// A stop before this leaves the watch to its next wake, which fails the same way.
		if recordErr == nil && isPermanent && permanent.Unwatch && last.WatchID != "" && w.Unwatch != nil {
			w.Unwatch(ctx, last.WatchID)
		}
		return true, recordErr
	}
	w.log().Info("delivered", "target", targetName, "subject", last.Subject, "event", last.EventID, "count", len(claim.Rows))
	return true, w.record(ctx, func(ctx context.Context) error {
		return w.Store.Delivered(ctx, claim, w.now())
	})
}

// record commits the outcome of a claim, past cancellation of ctx. Claimed
// rows block their stream until it lands, so a write the database refuses (a
// full disk, a lock another process holds) is retried until shutdown, after
// which the next start returns the rows to pending.
func (w *Worker) record(ctx context.Context, write func(context.Context) error) error {
	for attempt := 1; ; attempt++ {
		err := write(context.WithoutCancel(ctx))
		if err == nil || ctx.Err() != nil {
			return err
		}
		w.log().Error("record delivery outcome", "err", err)
		select {
		case <-ctx.Done():
		case <-time.After(w.backoff(attempt)):
		}
	}
}

func (w *Worker) backoff(attempt int) time.Duration {
	base := w.BackoffBase
	if base <= 0 {
		base = DefaultBackoffBase
	}
	capDur := w.BackoffMax
	if capDur <= 0 {
		capDur = DefaultBackoffMax
	}
	if base > capDur {
		base = capDur
	}
	d := base
	for i := 1; i < attempt && d < capDur; i++ {
		d *= 2
	}
	d = min(d, capDur)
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
