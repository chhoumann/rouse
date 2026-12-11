// Package outbox delivers queued wakes to targets with retries, leases and
// per-subject coalescing.
package outbox

import (
	"context"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"time"

	"github.com/chhoumann/rouse/internal/store"
	"github.com/chhoumann/rouse/internal/target"
	"github.com/chhoumann/rouse/internal/transition"
)

// Worker drains the outbox. Run one per database.
type Worker struct {
	Store   *store.Store
	Targets map[string]*target.Target
	Now     func() time.Time
	// Backoff after the nth failure is BackoffBase * 2^(n-1), capped at
	// BackoffMax, with jitter down to half.
	BackoffBase, BackoffMax time.Duration
	// Wake is signalled when new rows are queued.
	Wake <-chan struct{}
	Log  *slog.Logger
}

// Default backoff: retry quickly at first, then every 5 minutes at most, so a
// target that comes back is woken within 5 minutes.
const (
	DefaultBackoffBase = time.Second
	DefaultBackoffMax  = 5 * time.Minute
)

// Run delivers until ctx is done.
func (w *Worker) Run(ctx context.Context) {
	for {
		for {
			delivered, err := w.DeliverOne(ctx)
			if err != nil && ctx.Err() == nil {
				w.Log.Error("outbox", "err", err)
			}
			if !delivered || ctx.Err() != nil {
				break
			}
		}
		wait := time.Hour
		if at, ok, err := w.Store.NextAttemptAt(ctx); err == nil && ok {
			wait = max(at.Sub(w.Now()), 0) + time.Millisecond
		}
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-w.Wake:
		case <-timer.C:
		}
		timer.Stop()
	}
}

// DeliverOne claims and delivers one group of rows. It reports whether
// anything was claimed.
func (w *Worker) DeliverOne(ctx context.Context) (bool, error) {
	claim, err := w.Store.Claim(ctx, w.Now(), w.lease(), func(name string) bool {
		t := w.Targets[name]
		return t != nil && t.Coalesce
	})
	if err != nil || claim == nil {
		return false, err
	}
	// Record the outcome even if ctx is cancelled mid-delivery.
	rctx := context.WithoutCancel(ctx)
	last := claim.Rows[len(claim.Rows)-1]
	t := w.Targets[last.Target]
	if t == nil {
		return true, w.Store.Failed(rctx, claim, w.Now(), 0, fmt.Sprintf("no target named %q in config", last.Target))
	}
	env, err := envelope(claim.Rows)
	if err == nil {
		err = t.Deliver(ctx, env)
	}
	if err != nil {
		w.Log.Warn("delivery failed", "target", t.Name, "subject", last.Subject, "event", last.EventID, "attempt", last.Attempts, "err", err)
		return true, w.Store.Failed(rctx, claim, w.Now().Add(w.backoff(last.Attempts)), t.MaxAttempts, err.Error())
	}
	w.Log.Info("delivered", "target", t.Name, "subject", last.Subject, "event", last.EventID, "count", len(claim.Rows))
	return true, w.Store.Delivered(rctx, claim, w.Now())
}

// lease outlasts the slowest target's timeout, so a live delivery always
// records its outcome before its rows can be reclaimed. The extra 30s covers
// the store write after delivery, which waits at most busy_timeout (5s).
func (w *Worker) lease() time.Duration {
	longest := target.DefaultTimeout
	for _, t := range w.Targets {
		longest = max(longest, t.Timeout)
	}
	return longest + 30*time.Second
}

func (w *Worker) backoff(attempt int) time.Duration {
	d := w.BackoffBase
	for i := 1; i < attempt && d < w.BackoffMax; i++ {
		d *= 2
	}
	d = min(d, w.BackoffMax)
	return d/2 + rand.N(d/2+1)
}

// envelope builds one delivery from a claimed group: the newest row's
// transition, with the older ones listed as coalesced.
func envelope(rows []store.OutboxRow) (target.Envelope, error) {
	last := rows[len(rows)-1]
	env := target.Envelope{
		EventID: last.EventID, Subject: last.Subject, WatchID: last.WatchID, Route: last.Route,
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
