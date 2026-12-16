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
	Wake                    <-chan struct{}
	Log                     *slog.Logger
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

func (w *Worker) Run(ctx context.Context) {
	for {
		for {
			delivered, err := w.DeliverOne(ctx)
			if err != nil && ctx.Err() == nil {
				w.log().Error("outbox", "err", err)
			}
			if !delivered || ctx.Err() != nil {
				break
			}
		}
		wait := time.Hour
		if at, ok, err := w.Store.NextAttemptAt(ctx); err == nil && ok {
			wait = max(at.Sub(w.now()), 0) + time.Millisecond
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
	claim, err := w.Store.Claim(ctx, w.now(), w.lease(), func(name string) bool {
		t := w.Targets[name]
		return t != nil && t.Coalesce
	})
	if err != nil || claim == nil {
		return false, err
	}
	recordCtx := context.WithoutCancel(ctx)
	last := claim.Rows[len(claim.Rows)-1]
	t := w.Targets[last.Target]
	if t == nil {
		return true, w.Store.Failed(recordCtx, claim, w.now(), 0, fmt.Sprintf("no target named %q in config", last.Target))
	}
	env, err := envelope(claim.Rows)
	if err == nil {
		err = t.Deliver(ctx, env)
	}
	if err != nil {
		if ctx.Err() != nil {
			return true, w.Store.Release(recordCtx, claim, w.now())
		}
		// A row coalesced into a retrying backlog must not reset its backoff.
		attempts := 0
		for _, r := range claim.Rows {
			attempts = max(attempts, r.Attempts)
		}
		w.log().Warn("delivery failed", "target", t.Name, "subject", last.Subject, "event", last.EventID, "attempt", attempts, "err", err)
		return true, w.Store.Failed(recordCtx, claim, w.now().Add(w.backoff(attempts)), t.MaxAttempts, err.Error())
	}
	w.log().Info("delivered", "target", t.Name, "subject", last.Subject, "event", last.EventID, "count", len(claim.Rows))
	return true, w.Store.Delivered(recordCtx, claim, w.now())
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
