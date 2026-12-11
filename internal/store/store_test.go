package store

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/chhoumann/rouse/internal/transition"
)

var (
	ctx = context.Background()
	t0  = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
)

func open(t *testing.T, path string) *Store {
	t.Helper()
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

func tempDB(t *testing.T) string { return filepath.Join(t.TempDir(), "rouse.db") }

var statusPolicy = transition.Policy{EmitInitial: true}

// observe builds an update that evaluates obs under statusPolicy.
func observe(stream string, obs transition.Observation, targets ...string) Update {
	return Update{
		Stream: stream, Subject: stream, Targets: targets,
		Eval: func(prev transition.Snapshot) (transition.Snapshot, []transition.Transition) {
			return transition.Evaluate(prev, obs, statusPolicy, t0)
		},
	}
}

func TestOpenIsIdempotent(t *testing.T) {
	path := tempDB(t)
	s := open(t, path)
	if _, err := s.Apply(ctx, t0, Batch{Updates: []Update{observe("a", transition.Observation{"v": 1}, "bot")}}); err != nil {
		t.Fatal(err)
	}
	s.Close()
	s = open(t, path)
	events, err := s.Events(ctx, "", 10)
	if err != nil || len(events) != 1 {
		t.Fatalf("after reopen: %d events, err %v", len(events), err)
	}
}

func TestApplyDedupesDeliveries(t *testing.T) {
	s := open(t, tempDB(t))
	if err := s.SyncRoutes(ctx, []string{"alerts"}); err != nil {
		t.Fatal(err)
	}
	b := Batch{Route: "alerts", DeliveryID: "d1", Updates: []Update{observe("x", transition.Observation{"status": "firing"}, "bot")}}
	got, err := s.Apply(ctx, t0, b)
	if err != nil || got.Transitions != 1 {
		t.Fatalf("first delivery: %+v %v", got, err)
	}
	b.Updates = []Update{observe("x", transition.Observation{"status": "resolved"}, "bot")}
	if _, err := s.Apply(ctx, t0, b); !errors.Is(err, ErrDuplicate) {
		t.Fatalf("replayed delivery: err = %v, want ErrDuplicate", err)
	}
	if rows, _ := s.Outbox(ctx, "", 10); len(rows) != 1 {
		t.Fatalf("replayed delivery queued wakes: %d rows", len(rows))
	}
	routes, _ := s.Routes(ctx)
	if len(routes) != 1 || routes[0].Deliveries != 1 || routes[0].Duplicates != 1 {
		t.Fatalf("route stats = %+v", routes)
	}

	n, err := s.PruneDeliveries(ctx, t0.Add(time.Second))
	if err != nil || n != 1 {
		t.Fatalf("prune: %d %v", n, err)
	}
	if _, err := s.Apply(ctx, t0, b); err != nil {
		t.Fatalf("delivery after its ID was pruned: %v", err)
	}
}

// A batch that fails part way commits nothing, so the sender's retry with the
// same delivery ID still lands.
func TestApplyIsAllOrNothing(t *testing.T) {
	s := open(t, tempDB(t))
	cctx, cancel := context.WithCancel(ctx)
	failing := observe("b", transition.Observation{"v": 1}, "bot")
	inner := failing.Eval
	failing.Eval = func(prev transition.Snapshot) (transition.Snapshot, []transition.Transition) {
		cancel()
		return inner(prev)
	}
	b := Batch{Route: "r", DeliveryID: "d1", Updates: []Update{observe("a", transition.Observation{"v": 1}, "bot"), failing}}
	if _, err := s.Apply(cctx, t0, b); err == nil {
		t.Fatal("apply with a cancelled context succeeded")
	}
	if events, _ := s.Events(ctx, "", 10); len(events) != 0 {
		t.Fatalf("failed batch left %d events", len(events))
	}
	b.Updates = []Update{observe("a", transition.Observation{"v": 1}, "bot")}
	if got, err := s.Apply(ctx, t0, b); err != nil || got.Transitions != 1 {
		t.Fatalf("retry after failed batch: %+v %v", got, err)
	}
}

func TestWatchLifecycle(t *testing.T) {
	s := open(t, tempDB(t))
	w := Watch{ID: "w1", Subject: "acme/app#1", Spec: json.RawMessage(`{}`), Origin: OriginAPI, Interval: time.Minute, NextPollAt: t0, CreatedAt: t0}
	if err := s.PutWatch(ctx, w); err != nil {
		t.Fatal(err)
	}
	due, err := s.ClaimDuePolls(ctx, t0)
	if err != nil || len(due) != 1 {
		t.Fatalf("due = %d, err %v", len(due), err)
	}
	if due, _ = s.ClaimDuePolls(ctx, t0); len(due) != 0 {
		t.Fatal("a claimed poll was due again before its interval")
	}
	if at, ok, _ := s.NextPollAt(ctx); !ok || !at.Equal(t0.Add(time.Minute)) {
		t.Fatalf("next poll at %v %v", at, ok)
	}

	complete := Update{Stream: WatchStream("w1"), Subject: w.Subject, WatchID: "w1", Targets: []string{"bot"},
		Eval: func(prev transition.Snapshot) (transition.Snapshot, []transition.Transition) {
			return transition.Evaluate(prev, transition.Observation{"state": "merged"},
				transition.Policy{EmitInitial: true, AutoComplete: transition.Match{"state": {In: []string{"merged"}}}}, t0)
		}}
	if _, err := s.Apply(ctx, t0, Batch{Updates: []Update{complete}, Poll: "w1", PollNext: t0.Add(time.Minute)}); err != nil {
		t.Fatal(err)
	}
	if got, _ := s.Watch(ctx, "w1"); got.Status != Completed {
		t.Fatalf("status = %s, want completed", got.Status)
	}
	if _, ok, _ := s.NextPollAt(ctx); ok {
		t.Fatal("a completed watch is still scheduled")
	}

	// Updates for a watch that is gone are dropped, not recorded.
	if err := s.DeleteWatch(ctx, "w1"); err != nil {
		t.Fatal(err)
	}
	if got, _ := s.Apply(ctx, t0, Batch{Updates: []Update{complete}}); got.Transitions != 0 {
		t.Fatal("an update for a deleted watch emitted")
	}
	if err := s.DeleteWatch(ctx, "w1"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("second delete: %v", err)
	}
}

func TestFoldNudgesWatchesOnTheSubject(t *testing.T) {
	s := open(t, tempDB(t))
	w := Watch{ID: "w1", Subject: "acme/app#1", Spec: json.RawMessage(`{}`), Origin: OriginAPI, Interval: time.Hour, NextPollAt: t0.Add(time.Hour), CreatedAt: t0}
	if err := s.PutWatch(ctx, w); err != nil {
		t.Fatal(err)
	}
	u := observe("route:gh:acme/app#1", transition.Observation{"action": "synchronize"}, "bot")
	u.Subject, u.Fold = "acme/app#1", true
	got, err := s.Apply(ctx, t0, Batch{Updates: []Update{u}})
	if err != nil || got.Nudged != 1 || got.Transitions != 0 {
		t.Fatalf("fold onto a watched subject: %+v %v", got, err)
	}
	if due, _ := s.ClaimDuePolls(ctx, t0); len(due) != 1 {
		t.Fatal("the nudged watch is not due")
	}
	u.Subject = "acme/app#2"
	if got, _ := s.Apply(ctx, t0, Batch{Updates: []Update{u}}); got.Transitions != 1 {
		t.Fatalf("fold with no watch on the subject: %+v", got)
	}
}
