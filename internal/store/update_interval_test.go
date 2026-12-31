package store

import (
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/chhoumann/rouse/internal/transition"
)

func TestUpdateWatchInterval(t *testing.T) {
	t.Parallel()
	s := open(t, tempDB(t))
	now := t0
	s.SetNow(func() time.Time { return now })

	// Create an active API watch with a baseline snapshot, cursor, and event history.
	initObs := Update{
		Stream:   WatchStream("w_api"),
		Subject:  "github.repo:acme/app",
		WatchID:  "w_api",
		WatchRef: "ref-1",
		Targets:  []string{"bot"},
		Cursor:   json.RawMessage(`{"polled":true,"comment_mark":"2026-01-01T00:00:00Z"}`),
		Eval: func(prev transition.Snapshot) (transition.Snapshot, *transition.Transition, error) {
			return transition.Evaluate(prev, transition.Observation{"v": 1}, statusPolicy, t0)
		},
	}
	inserted, res, err := s.InsertWatchWithBaseline(ctx, Watch{
		ID:         "w_api",
		Subject:    "github.repo:acme/app",
		ResetKey:   "acme/app",
		Ref:        "ref-1",
		Spec:       json.RawMessage(`{"id":"w_api","kind":"github.repo","ref":"acme/app","target":"bot","interval":"5m"}`),
		Origin:     OriginAPI,
		Interval:   5 * time.Minute,
		LastPollAt: t0,
	}, t0, &initObs)
	if err != nil || !inserted || !res.Active {
		t.Fatalf("InsertWatchWithBaseline: inserted=%v active=%v err=%v", inserted, res.Active, err)
	}

	rewrite := func(iv string) func(json.RawMessage) (json.RawMessage, error) {
		return func(raw json.RawMessage) (json.RawMessage, error) {
			var doc map[string]any
			if err := json.Unmarshal(raw, &doc); err != nil {
				return nil, err
			}
			doc["interval"] = iv
			return json.Marshal(doc)
		}
	}

	// 1. Extending interval 5m -> 1h at t0+2m pushes next_poll_at to last_poll_at + 1h,
	//    preserving ID, snapshot, cursor, and events.
	now = t0.Add(2 * time.Minute)
	updated, err := s.UpdateWatchInterval(ctx, "w_api", time.Hour, rewrite("1h"))
	if err != nil {
		t.Fatalf("UpdateWatchInterval(1h): %v", err)
	}
	if updated.ID != "w_api" || updated.Interval != time.Hour || !updated.NextPollAt.Equal(t0.Add(time.Hour)) {
		t.Fatalf("updated = %+v, want interval=1h next_poll_at=%v", updated, t0.Add(time.Hour))
	}
	if cur, err := s.Cursor(ctx, WatchStream("w_api")); err != nil || string(cur) != `{"polled":true,"comment_mark":"2026-01-01T00:00:00Z"}` {
		t.Fatalf("cursor changed after interval update: %s (err %v)", cur, err)
	}
	if evs, _, err := s.EventsPage(ctx, "github.repo:acme/app", Page{Limit: 10}); err != nil || len(evs) != 1 {
		t.Fatalf("events changed after interval update: %d (err %v)", len(evs), err)
	}

	// 2. Shrinking interval 1h -> 1m at t0+2m clamps next_poll_at to now (since t0+1m < t0+2m).
	updated, err = s.UpdateWatchInterval(ctx, "w_api", time.Minute, rewrite("1m"))
	if err != nil {
		t.Fatalf("UpdateWatchInterval(1m): %v", err)
	}
	if updated.Interval != time.Minute || !updated.NextPollAt.Equal(now) {
		t.Fatalf("shrunk interval = %+v, want interval=1m next_poll_at=%v", updated, now)
	}

	// 3. Active hold_until (e.g. rate limit) is never pulled earlier by UpdateWatchInterval.
	hold := now.Add(30 * time.Minute)
	if err := s.RecordPoll(ctx, "w_api", now, hold, "rate limited until "+hold.Format(time.RFC3339)); err != nil {
		t.Fatal(err)
	}
	updated, err = s.UpdateWatchInterval(ctx, "w_api", 2*time.Minute, rewrite("2m"))
	if err != nil {
		t.Fatalf("UpdateWatchInterval during hold: %v", err)
	}
	if updated.Interval != 2*time.Minute || !updated.NextPollAt.Equal(hold) || !updated.HoldUntil.Equal(hold) {
		t.Fatalf("update during hold = %+v, want next_poll_at=%v hold_until=%v", updated, hold, hold)
	}

	// 4. Never-polled watch stays due at now.
	now = t0.Add(4 * time.Minute)
	insert(t, s, Watch{
		ID:         "w_fresh",
		Subject:    "http.json:http://x",
		Spec:       json.RawMessage(`{"interval":"5m"}`),
		Origin:     OriginAPI,
		Interval:   5 * time.Minute,
		NextPollAt: t0,
		CreatedAt:  t0,
	})
	updated, err = s.UpdateWatchInterval(ctx, "w_fresh", time.Hour, rewrite("1h"))
	if err != nil {
		t.Fatalf("UpdateWatchInterval(w_fresh): %v", err)
	}
	if updated.Interval != time.Hour || !updated.NextPollAt.Equal(now) {
		t.Fatalf("never-polled update = %+v, want next_poll_at=%v", updated, now)
	}

	// 5. Pending folded delivery keeps its nudged next_poll_at intact.
	insert(t, s, Watch{
		ID:         "w_folded",
		Subject:    "github.pr:acme/app#9",
		Spec:       json.RawMessage(`{"interval":"5m"}`),
		Origin:     OriginAPI,
		Interval:   5 * time.Minute,
		LastPollAt: now,
		NextPollAt: now.Add(5 * time.Minute),
		CreatedAt:  t0,
	})
	if err := s.Reconcile(ctx, []Route{{Name: "gh", Fold: true}}, nil, now); err != nil {
		t.Fatal(err)
	}
	fold := observe(RouteStream("gh", "github.pr:acme/app#9"), transition.Observation{"v": 2}, "bot")
	fold.Subject, fold.Route, fold.Fold = "github.pr:acme/app#9", "gh", true
	if res, err := s.Apply(ctx, now, Batch{Updates: []Update{fold}}); err != nil || res.Nudged != 1 {
		t.Fatalf("fold apply: res=%+v err=%v", res, err)
	}
	updated, err = s.UpdateWatchInterval(ctx, "w_folded", time.Hour, rewrite("1h"))
	if err != nil {
		t.Fatalf("UpdateWatchInterval(w_folded): %v", err)
	}
	if updated.Interval != time.Hour || !updated.NextPollAt.Equal(now) {
		t.Fatalf("folded watch lost nudge: interval=%v next_poll_at=%v want %v", updated.Interval, updated.NextPollAt, now)
	}

	// 6. Rejections: missing, config, completed, expired, and past-expires_at active watches.
	if _, err := s.UpdateWatchInterval(ctx, "w_missing", time.Hour, rewrite("1h")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing watch: err = %v, want ErrNotFound", err)
	}
	insert(t, s, Watch{
		ID:         "w_cfg",
		Subject:    "github.repo:acme/cfg",
		Spec:       json.RawMessage(`{"interval":"5m"}`),
		Origin:     OriginConfig,
		Interval:   5 * time.Minute,
		NextPollAt: now,
		CreatedAt:  t0,
	})
	if _, err := s.UpdateWatchInterval(ctx, "w_cfg", time.Hour, rewrite("1h")); !errors.Is(err, ErrConfigWatch) {
		t.Fatalf("config watch: err = %v, want ErrConfigWatch", err)
	}
	if w, _ := s.Watch(ctx, "w_cfg"); w.Interval != 5*time.Minute {
		t.Fatalf("rejected config watch mutated: %+v", w)
	}

	insert(t, s, Watch{
		ID:         "w_done",
		Subject:    "github.pr:acme/app#2",
		Spec:       json.RawMessage(`{"interval":"5m"}`),
		Origin:     OriginAPI,
		Interval:   5 * time.Minute,
		NextPollAt: now,
		CreatedAt:  t0,
	})
	if _, err := s.db.Exec(`UPDATE watches SET status = ? WHERE id = 'w_done'`, Completed); err != nil {
		t.Fatal(err)
	}
	if _, err := s.UpdateWatchInterval(ctx, "w_done", time.Hour, rewrite("1h")); !errors.Is(err, ErrNotActive) {
		t.Fatalf("completed watch: err = %v, want ErrNotActive", err)
	}

	insert(t, s, Watch{
		ID:         "w_past_exp",
		Subject:    "github.pr:acme/app#3",
		Spec:       json.RawMessage(`{"interval":"5m"}`),
		Origin:     OriginAPI,
		Interval:   5 * time.Minute,
		ExpiresAt:  now.Add(time.Minute),
		NextPollAt: now,
		CreatedAt:  t0,
	})
	now = now.Add(time.Minute)
	if _, err := s.UpdateWatchInterval(ctx, "w_past_exp", time.Hour, rewrite("1h")); !errors.Is(err, ErrNotActive) {
		t.Fatalf("past-expiry watch: err = %v, want ErrNotActive", err)
	}
}

func TestUpdateWatchIntervalTighteningWhileFoldInFlight(t *testing.T) {
	t.Parallel()
	s := open(t, tempDB(t))
	now := t0
	s.SetNow(func() time.Time { return now })

	insert(t, s, Watch{
		ID:         "w_inflight",
		Subject:    "github.pr:acme/app#42",
		Spec:       json.RawMessage(`{"interval":"1h"}`),
		Origin:     OriginAPI,
		Interval:   time.Hour,
		LastPollAt: t0,
		NextPollAt: t0.Add(time.Hour),
		CreatedAt:  t0,
	})
	if err := s.Reconcile(ctx, []Route{{Name: "gh", Fold: true}}, nil, now); err != nil {
		t.Fatal(err)
	}

	// Fold nudges the watch at t0+10m, then ClaimDuePolls claims it and pushes
	// next_poll_at out by the old 1h interval (t0+1h10m) while fold_watches
	// still holds the row during the in-flight poll.
	now = t0.Add(10 * time.Minute)
	fold := observe(RouteStream("gh", "github.pr:acme/app#42"), transition.Observation{"v": 1}, "bot")
	fold.Subject, fold.Route, fold.Fold = "github.pr:acme/app#42", "gh", true
	if res, err := s.Apply(ctx, now, Batch{Updates: []Update{fold}}); err != nil || res.Nudged != 1 {
		t.Fatalf("fold apply: res=%+v err=%v", res, err)
	}
	if due, err := s.ClaimDuePolls(ctx, now); err != nil || len(due) != 1 || due[0].ID != "w_inflight" {
		t.Fatalf("ClaimDuePolls: due=%+v err=%v", due, err)
	}

	// Tightening interval 1h -> 5m at t0+11m while the fold poll is in flight
	// must pull next_poll_at forward (not leave it stuck at t0+1h10m).
	now = t0.Add(11 * time.Minute)
	updated, err := s.UpdateWatchInterval(ctx, "w_inflight", 5*time.Minute, func(raw json.RawMessage) (json.RawMessage, error) {
		return json.RawMessage(`{"interval":"5m"}`), nil
	})
	if err != nil {
		t.Fatalf("UpdateWatchInterval: %v", err)
	}
	if !updated.NextPollAt.Equal(now) {
		t.Fatalf("in-flight fold watch stuck at old interval: next_poll_at=%v, want %v", updated.NextPollAt, now)
	}
}
