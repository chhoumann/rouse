package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/chhoumann/rouse/internal/transition"
)

var (
	ctx = context.Background()
	t0  = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
)

// Tests mostly wait for commits to reach the disk, so more of them run at once
// than there are CPUs. A -parallel flag still wins.
func TestMain(m *testing.M) {
	flag.Set("test.parallel", "16")
	os.Exit(m.Run())
}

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

func mustCompilePolicy(cfg transition.PolicyConfig) transition.Policy {
	p, err := transition.Compile(cfg)
	if err != nil {
		panic(err)
	}
	return p
}

var statusPolicy = mustCompilePolicy(transition.PolicyConfig{EmitInitial: true})

func observe(stream string, obs transition.Observation, targets ...string) Update {
	return Update{
		Stream: stream, Subject: stream, Targets: targets,
		Eval: func(prev transition.Snapshot) (transition.Snapshot, *transition.Transition, error) {
			return transition.Evaluate(prev, obs, statusPolicy, t0)
		},
	}
}

func TestOpenIsIdempotent(t *testing.T) {
	t.Parallel()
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
	t.Parallel()
	s := open(t, tempDB(t))
	if err := s.Reconcile(ctx, []Route{{Name: "alerts"}}, nil, t0); err != nil {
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

func TestApplyIsAllOrNothing(t *testing.T) {
	t.Parallel()
	s := open(t, tempDB(t))
	cctx, cancel := context.WithCancel(ctx)
	failing := observe("b", transition.Observation{"v": 1}, "bot")
	inner := failing.Eval
	failing.Eval = func(prev transition.Snapshot) (transition.Snapshot, *transition.Transition, error) {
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
	t.Parallel()
	s := open(t, tempDB(t))
	w := Watch{ID: "w1", Subject: "acme/app#1", Spec: json.RawMessage(`{}`), Origin: OriginAPI, Interval: time.Minute, NextPollAt: t0, CreatedAt: t0}
	insert(t, s, w)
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

	completePolicy := mustCompilePolicy(transition.PolicyConfig{EmitInitial: true, AutoComplete: transition.Match{"state": {In: []string{"merged"}}}})
	complete := Update{Stream: WatchStream("w1"), Subject: w.Subject, WatchID: "w1", Targets: []string{"bot"},
		Eval: func(prev transition.Snapshot) (transition.Snapshot, *transition.Transition, error) {
			return transition.Evaluate(prev, transition.Observation{"state": "merged"}, completePolicy, t0)
		}}
	got, err := s.Apply(ctx, t0, Batch{Updates: []Update{complete}, Poll: "w1"})
	if err != nil {
		t.Fatal(err)
	}
	if got.Active {
		t.Fatal("Apply reported a just-completed watch as active")
	}
	if got, _ := s.Watch(ctx, "w1"); got.Status != Completed {
		t.Fatalf("status = %s, want completed", got.Status)
	}
	if _, ok, _ := s.NextPollAt(ctx); ok {
		t.Fatal("a completed watch is still scheduled")
	}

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
	t.Parallel()
	s := open(t, tempDB(t))
	insert(t, s, Watch{ID: "w1", Subject: "acme/app#1", Spec: json.RawMessage(`{}`), Origin: OriginAPI, Interval: time.Hour, NextPollAt: t0.Add(time.Hour), CreatedAt: t0})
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

func unfoldBot(route, subject string, obs transition.Observation, at time.Time) Update {
	u := observe(RouteStream(route, subject), obs, "bot")
	u.Subject, u.Route, u.Observation = subject, route, obs
	return u
}

// A poll holds on to the last fold it covers while another drops that fold. The
// next fold must not take over its id.
func TestFoldIDsAreNotReused(t *testing.T) {
	t.Parallel()
	s := open(t, tempDB(t))
	insert(t, s, Watch{ID: "w1", Subject: "x", Spec: json.RawMessage(`{}`), Origin: OriginAPI, Interval: time.Hour, NextPollAt: t0, CreatedAt: t0})
	fold := unfoldBot("r", "x", transition.Observation{"v": 1}, t0)
	fold.Fold = true
	for _, want := range []int64{1, 2} {
		if _, err := s.Apply(ctx, t0, Batch{Updates: []Update{fold}}); err != nil {
			t.Fatal(err)
		}
		if id, err := s.LastFold(ctx); err != nil || id != want {
			t.Fatalf("fold id %d (err %v), want %d", id, err, want)
		}
		if _, err := s.Apply(ctx, t0, Batch{Poll: "w1", Folded: want}); err != nil {
			t.Fatal(err)
		}
	}
}

// A waiting delivery still has to be compared with the route's last state.
func TestPruneKeepsTheSnapshotOfAWaitingFold(t *testing.T) {
	t.Parallel()
	s := open(t, tempDB(t))
	for _, subject := range []string{"x", "idle"} {
		if _, err := s.Apply(ctx, t0, Batch{Updates: []Update{unfoldBot("r", subject, transition.Observation{"v": 1}, t0)}}); err != nil {
			t.Fatal(err)
		}
	}
	c, err := s.Claim(ctx, "bot", t0, false)
	for ; err == nil && c != nil; c, err = s.Claim(ctx, "bot", t0, false) {
		if err := s.Delivered(ctx, c, t0); err != nil {
			t.Fatal(err)
		}
	}
	if err != nil {
		t.Fatal(err)
	}
	insert(t, s, Watch{ID: "w1", Subject: "x", Spec: json.RawMessage(`{}`), Origin: OriginAPI, Interval: time.Hour, NextPollAt: t0, CreatedAt: t0})
	fold := unfoldBot("r", "x", transition.Observation{"v": 2}, t0)
	fold.Fold = true
	if _, err := s.Apply(ctx, t0, Batch{Updates: []Update{fold}}); err != nil {
		t.Fatal(err)
	}
	if st, err := s.PruneHistory(ctx, t0.Add(time.Hour)); err != nil || st.Snapshots != 1 {
		t.Fatalf("pruned %+v (err %v), want only the idle snapshot gone", st, err)
	}
	var left string
	if err := s.db.QueryRow(`SELECT subject FROM snapshots`).Scan(&left); err != nil || left != "x" {
		t.Fatalf("kept the snapshot of %q (err %v), want x", left, err)
	}
}

// Deadlines are stored in milliseconds, so one later in the commit's own
// millisecond has passed. The watch must not go in active with its verified
// observation dropped.
func TestInsertWatchWithADeadlineInTheSameMillisecond(t *testing.T) {
	t.Parallel()
	s := open(t, tempDB(t))
	at := t0.Add(200 * time.Microsecond)
	s.SetNow(func() time.Time { return at })
	u := observe(WatchStream("w1"), transition.Observation{"status": "done"}, "bot")
	u.WatchID = "w1"
	ok, got, err := s.InsertWatchWithBaseline(ctx, Watch{ID: "w1", Subject: "x", Spec: json.RawMessage(`{}`), Origin: OriginAPI,
		Interval: time.Hour, ExpiresAt: at.Add(700 * time.Microsecond)}, at, &u)
	if err != nil || !ok || got.Active || got.Transitions != 1 {
		t.Fatalf("inserted %v, %+v, %v; want one expired wake and no active watch", ok, got, err)
	}
	if w, err := s.Watch(ctx, "w1"); err != nil || w.Status != Expired {
		t.Fatalf("status %q (err %v), want expired", w.Status, err)
	}
}

// A folded delivery waits only for a poll that can still report its change.
func TestFolds(t *testing.T) {
	t.Parallel()
	at := func(n int) time.Time { return t0.Add(time.Duration(n) * time.Second) }
	backoff := func(time.Duration, int) time.Duration { return time.Hour }
	for name, tc := range map[string]struct {
		poll func(s *Store) error
		want string
	}{
		"a poll started later succeeds": {want: "dropped", poll: func(s *Store) error {
			_, err := s.Apply(ctx, at(3), Batch{Poll: "w1", Folded: 1})
			return err
		}},
		"a poll started earlier succeeds": {want: "waiting", poll: func(s *Store) error {
			_, err := s.Apply(ctx, at(3), Batch{Poll: "w1"})
			return err
		}},
		"a poll started earlier completes the watch": {want: "evaluated", poll: func(s *Store) error {
			done := observe(WatchStream("w1"), transition.Observation{"v": 0})
			done.WatchID, done.Eval = "w1", func(transition.Snapshot) (transition.Snapshot, *transition.Transition, error) {
				return transition.Snapshot{Completed: true}, nil, nil
			}
			_, err := s.Apply(ctx, at(3), Batch{Poll: "w1", Updates: []Update{done}})
			return err
		}},
		"another subject's watch polls": {want: "waiting", poll: func(s *Store) error {
			_, err := s.Apply(ctx, at(3), Batch{Poll: "other", Folded: 1})
			return err
		}},
		"the route leaves the config": {want: "dropped", poll: func(s *Store) error {
			return s.Reconcile(ctx, nil, nil, at(3))
		}},
		"a poll fails in passing": {want: "waiting", poll: func(s *Store) error {
			_, err := s.RecordPollFailure(ctx, PollFailure{WatchID: "w1", Started: at(2), Threshold: 5, Backoff: backoff})
			return err
		}},
		"the watch backs off": {want: "evaluated", poll: func(s *Store) error {
			_, err := s.RecordPollFailure(ctx, PollFailure{WatchID: "w1", Started: at(2), Permanent: true, Backoff: backoff})
			return err
		}},
		"the upstream asks to wait": {want: "evaluated", poll: func(s *Store) error {
			return s.RecordPoll(ctx, "w1", at(2), at(3600), "rate limited")
		}},
	} {
		t.Run(name, func(t *testing.T) {
			s := open(t, tempDB(t))
			s.SetNow(func() time.Time { return at(3) })
			for id, subject := range map[string]string{"w1": "x", "other": "y"} {
				insert(t, s, Watch{ID: id, Subject: subject, Spec: json.RawMessage(`{}`), Origin: OriginAPI, Interval: time.Hour, NextPollAt: t0, CreatedAt: t0})
			}
			fold := unfoldBot("r", "x", transition.Observation{"v": 1}, at(1))
			fold.Fold = true
			s.Unfold = unfoldBot
			if got, err := s.Apply(ctx, at(1), Batch{Updates: []Update{fold}}); err != nil || got.Nudged != 1 || got.Transitions != 0 {
				t.Fatalf("fold: %+v %v", got, err)
			}
			if last, err := s.LastFold(ctx); err != nil || last != 1 {
				t.Fatalf("last fold %d (err %v), want 1", last, err)
			}
			if err := tc.poll(s); err != nil {
				t.Fatal(err)
			}
			rows, err := s.Outbox(ctx, "", 10)
			if err != nil {
				t.Fatal(err)
			}
			c, err := s.Counts(ctx)
			if err != nil {
				t.Fatal(err)
			}
			got := map[[2]int]string{{1, 0}: "waiting", {0, 1}: "evaluated", {0, 0}: "dropped"}[[2]int{c.Folds, len(rows)}]
			if got != tc.want {
				t.Fatalf("%d folds and %d wakes, want the delivery %s", c.Folds, len(rows), tc.want)
			}
		})
	}
}

// A watch that starts over takes the changed state as its baseline, so the
// deliveries folded on it before are the route's again.
func TestFoldLeavesAWatchThatStartsOver(t *testing.T) {
	t.Parallel()
	s := open(t, tempDB(t))
	s.Unfold = unfoldBot
	s.SetNow(func() time.Time { return t0 })
	routes := []Route{{Name: "r", Fold: true}}
	w := configWatch("w1", "x")
	if err := s.Reconcile(ctx, routes, []Watch{w}, t0); err != nil {
		t.Fatal(err)
	}
	fold := unfoldBot("r", "x", transition.Observation{"v": 1}, t0)
	fold.Fold = true
	if got, err := s.Apply(ctx, t0, Batch{Updates: []Update{fold}}); err != nil || got.Nudged != 1 {
		t.Fatalf("fold: %+v %v", got, err)
	}
	w.ResetKey = "another target"
	if err := s.Reconcile(ctx, routes, []Watch{w}, t0); err != nil {
		t.Fatal(err)
	}
	if rows, err := s.Outbox(ctx, "", 10); err != nil || len(rows) != 1 {
		t.Fatalf("%d wakes (err %v), want the folded delivery's", len(rows), err)
	}
}

// A watch back from a hold must not keep an older delivery waiting while a
// newer one, folded during the hold, goes out.
func TestFoldsStayInOrderAcrossAHold(t *testing.T) {
	t.Parallel()
	s := open(t, tempDB(t))
	s.Unfold = unfoldBot
	now := t0
	s.SetNow(func() time.Time { return now })
	for _, id := range []string{"w1", "w2"} {
		insert(t, s, Watch{ID: id, Subject: "x", Spec: json.RawMessage(`{}`), Origin: OriginAPI, Interval: time.Hour, NextPollAt: t0, CreatedAt: t0})
	}
	hook := func(v, nudged int) {
		t.Helper()
		fold := unfoldBot("r", "x", transition.Observation{"v": v}, now)
		fold.Fold = true
		if got, err := s.Apply(ctx, now, Batch{Updates: []Update{fold}}); err != nil || got.Nudged != nudged {
			t.Fatalf("fold %d: %+v (err %v), want %d nudged", v, got, err, nudged)
		}
	}
	hook(1, 2)
	if err := s.RecordPoll(ctx, "w1", now, now.Add(time.Minute), "rate limited"); err != nil {
		t.Fatal(err)
	}
	hook(2, 1)
	now = now.Add(time.Minute)
	for _, id := range []string{"w2", "w1"} {
		if err := s.DeleteWatch(ctx, id); err != nil {
			t.Fatal(err)
		}
	}
	evs, err := s.Events(ctx, "x", 10)
	if err != nil || len(evs) != 2 {
		t.Fatalf("%d events (err %v), want 2", len(evs), err)
	}
	slices.SortFunc(evs, func(a, b Event) int { return int(a.ID - b.ID) })
	for i, want := range []string{`"v":1`, `"v":2`} {
		if !strings.Contains(string(evs[i].Transition), want) {
			t.Errorf("event %d is %s, want %s", i, evs[i].Transition, want)
		}
	}
}

func insert(t *testing.T, s *Store, w Watch) {
	t.Helper()
	if ok, got, err := s.InsertWatchWithBaseline(ctx, w, t0, nil); err != nil || !ok || !got.Active {
		t.Fatalf("insert %s: ok=%v active=%v err=%v", w.ID, ok, got.Active, err)
	}
}

func TestInsertWatchNeverRepurposesAnID(t *testing.T) {
	t.Parallel()
	s := open(t, tempDB(t))
	insert(t, s, Watch{ID: "w1", Subject: "github.pr:a/b#1", Spec: json.RawMessage(`{}`), Origin: OriginAPI, Interval: time.Minute, NextPollAt: t0, CreatedAt: t0})
	ok, _, err := s.InsertWatchWithBaseline(ctx, Watch{ID: "w1", Subject: "github.pr:evil/x#9", Spec: json.RawMessage(`{}`), Origin: OriginAPI, Interval: time.Minute, NextPollAt: t0, CreatedAt: t0}, t0, nil)
	if err != nil || ok {
		t.Fatalf("insert over a taken id: ok=%v err=%v", ok, err)
	}
	if w, _ := s.Watch(ctx, "w1"); w.Subject != "github.pr:a/b#1" {
		t.Fatalf("a colliding insert repurposed the watch: subject %q", w.Subject)
	}
}

func configWatch(id, subject string) Watch {
	return Watch{ID: id, Subject: subject, Spec: json.RawMessage(`{}`), Interval: time.Minute}
}

func TestReconcileRetargetStartsOver(t *testing.T) {
	t.Parallel()
	s := open(t, tempDB(t))
	if err := s.Reconcile(ctx, nil, []Watch{configWatch("rel", "github.pr:a/b#1")}, t0); err != nil {
		t.Fatal(err)
	}
	mergedPolicy := mustCompilePolicy(transition.PolicyConfig{AutoComplete: transition.Match{"state": {In: []string{"merged"}}}})
	merged := Update{Stream: WatchStream("rel"), Subject: "github.pr:a/b#1", WatchID: "rel",
		Eval: func(prev transition.Snapshot) (transition.Snapshot, *transition.Transition, error) {
			return transition.Evaluate(prev, transition.Observation{"state": "merged"}, mergedPolicy, t0)
		}}
	if _, err := s.Apply(ctx, t0, Batch{Updates: []Update{merged}, Poll: "rel"}); err != nil {
		t.Fatal(err)
	}

	later := t0.Add(time.Hour)
	if err := s.Reconcile(ctx, nil, []Watch{configWatch("rel", "github.pr:a/b#1")}, later); err != nil {
		t.Fatal(err)
	}
	if w, _ := s.Watch(ctx, "rel"); w.Status != Completed {
		t.Fatalf("unchanged subject lost its status: %s", w.Status)
	}

	if err := s.Reconcile(ctx, nil, []Watch{configWatch("rel", "github.pr:a/b#2")}, later); err != nil {
		t.Fatal(err)
	}
	w, _ := s.Watch(ctx, "rel")
	if w.Subject != "github.pr:a/b#2" || w.Status != Active || !w.NextPollAt.Equal(later) || !w.LastPollAt.IsZero() {
		t.Fatalf("retargeted watch kept stale state: %+v", w)
	}
	var n int
	s.db.QueryRow(`SELECT COUNT(*) FROM snapshots WHERE stream = ?`, WatchStream("rel")).Scan(&n)
	if n != 0 {
		t.Fatal("retargeted watch kept the old subject's snapshot")
	}
}

func TestReconcileIsAllOrNothing(t *testing.T) {
	t.Parallel()
	s := open(t, tempDB(t))
	if err := s.Reconcile(ctx, []Route{{Name: "old"}}, []Watch{configWatch("keep", "x:1")}, t0); err != nil {
		t.Fatal(err)
	}
	insert(t, s, Watch{ID: "api1", Subject: "x:2", Spec: json.RawMessage(`{}`), Origin: OriginAPI, Interval: time.Minute, NextPollAt: t0, CreatedAt: t0})

	err := s.Reconcile(ctx, []Route{{Name: "new"}}, []Watch{configWatch("fresh", "x:3"), configWatch("api1", "x:4")}, t0)
	if err == nil {
		t.Fatal("a config watch took over an API watch's id")
	}
	if routes, _ := s.Routes(ctx); len(routes) != 1 || routes[0].Name != "old" {
		t.Fatalf("failed reconcile changed routes: %+v", routes)
	}
	if _, err := s.Watch(ctx, "fresh"); !errors.Is(err, ErrNotFound) {
		t.Fatal("failed reconcile inserted a watch")
	}
	if _, err := s.Watch(ctx, "keep"); err != nil {
		t.Fatal("failed reconcile pruned a watch")
	}

	if err := s.Reconcile(ctx, nil, nil, t0); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Watch(ctx, "keep"); !errors.Is(err, ErrNotFound) {
		t.Fatal("a config watch dropped from the config was not pruned")
	}
	if _, err := s.Watch(ctx, "api1"); err != nil {
		t.Fatal("reconcile pruned an API watch")
	}
	if routes, _ := s.Routes(ctx); len(routes) != 0 {
		t.Fatalf("routes after an empty config: %+v", routes)
	}
}

func TestStreamKeysDoNotAlias(t *testing.T) {
	t.Parallel()
	s := open(t, tempDB(t))
	a, b := observe(RouteStream("a", "b:c"), transition.Observation{"v": 1}, "bot"), observe(RouteStream("a:b", "c"), transition.Observation{"v": 1}, "bot")
	got, err := s.Apply(ctx, t0, Batch{Updates: []Update{a, b}})
	if err != nil || got.Transitions != 2 {
		t.Fatalf("route a subject b:c and route a:b subject c shared a snapshot: %+v %v", got, err)
	}
}

// A fold that nudges a watch while it is being polled must survive the
// poll's bookkeeping, or the nudge waits a full interval.
func TestPollKeepsANudgeButHonorsRateLimits(t *testing.T) {
	t.Parallel()
	s := open(t, tempDB(t))
	insert(t, s, Watch{ID: "w1", Subject: "x", Spec: json.RawMessage(`{}`), Origin: OriginAPI, Interval: time.Hour, NextPollAt: t0, CreatedAt: t0})
	if due, _ := s.ClaimDuePolls(ctx, t0); len(due) != 1 {
		t.Fatal("not due")
	}
	nudge := observe("route:r:x", transition.Observation{"v": 1})
	nudge.Subject, nudge.Fold = "x", true
	if got, _ := s.Apply(ctx, t0.Add(time.Second), Batch{Updates: []Update{nudge}}); got.Nudged != 1 {
		t.Fatal("fold did not nudge")
	}
	got, err := s.Apply(ctx, t0, Batch{Poll: "w1"})
	if err != nil || !got.Active {
		t.Fatalf("poll: %+v %v", got, err)
	}
	if w, _ := s.Watch(ctx, "w1"); !w.NextPollAt.Equal(t0.Add(time.Second)) || !w.LastPollAt.Equal(t0) {
		t.Fatalf("poll completion overwrote the nudge: next %v, last %v", w.NextPollAt, w.LastPollAt)
	}

	until := t0.Add(30 * time.Minute)
	if err := s.RecordPoll(ctx, "w1", t0, until, "rate limited"); err != nil {
		t.Fatal(err)
	}
	if w, _ := s.Watch(ctx, "w1"); !w.NextPollAt.Equal(until) || w.LastError != "rate limited" {
		t.Fatalf("rate limit not honored: next %v, err %q", w.NextPollAt, w.LastError)
	}
}

func TestOpenRejectsNewerSchemaVersionWithoutDowngrading(t *testing.T) {
	t.Parallel()
	path := tempDB(t)
	s := open(t, path)
	if _, err := s.db.Exec(`PRAGMA user_version = 99`); err != nil {
		t.Fatal(err)
	}
	s.Close()

	if reopened, err := Open(path); err == nil {
		reopened.Close()
		t.Fatal("Open succeeded on a database with user_version = 99")
	}

	raw, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	var version int
	if err := raw.QueryRow(`PRAGMA user_version`).Scan(&version); err != nil {
		t.Fatal(err)
	}
	if version != 99 {
		t.Fatalf("user_version = %d, want 99 (Open downgraded it)", version)
	}
}

func TestOpenMigratesV1ToCurrentPreservingRows(t *testing.T) {
	t.Parallel()
	path := tempDB(t)
	raw, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := raw.Exec(`PRAGMA foreign_keys = ON`); err != nil {
		raw.Close()
		t.Fatal(err)
	}
	// Seed a real v1 database using migrations[0] and user_version = 1.
	if _, err := raw.Exec(migrations[0]); err != nil {
		raw.Close()
		t.Fatal(err)
	}
	if _, err := raw.Exec(`PRAGMA user_version = 1`); err != nil {
		raw.Close()
		t.Fatal(err)
	}
	for i, st := range []string{Pending, Delivering, Delivered, Dead} {
		id := i + 1
		if _, err := raw.Exec(`INSERT INTO events (id, stream, subject, kind, summary, transition, created_at) VALUES (?, 's', 'sub', 'substantive', ?, '{"kind":"substantive","state":{}}', 100)`,
			id, "ev-"+st); err != nil {
			raw.Close()
			t.Fatal(err)
		}
		leaseUntil, leaseToken, lastErr, deliveredAt := int64(0), "", "", int64(0)
		if st == Delivering {
			leaseUntil, leaseToken = 999999, "tok-abc"
		}
		if st == Dead {
			lastErr = "boom"
		}
		if st == Delivered {
			deliveredAt = 200
		}
		if _, err := raw.Exec(`INSERT INTO outbox (id, event_id, stream, target, args, status, attempts, next_attempt_at, lease_until, lease_token, last_error, created_at, delivered_at)
			VALUES (?, ?, 's', 'bot', '{"k":"v"}', ?, 1, 150, ?, ?, ?, 100, ?)`,
			id, id, st, leaseUntil, leaseToken, lastErr, deliveredAt); err != nil {
			raw.Close()
			t.Fatal(err)
		}
	}
	if err := raw.Close(); err != nil {
		t.Fatal(err)
	}

	s := open(t, path)

	var version, fk int
	if err := s.db.QueryRow(`PRAGMA user_version`).Scan(&version); err != nil {
		t.Fatal(err)
	}
	if version != len(migrations) {
		t.Fatalf("user_version = %d, want %d", version, len(migrations))
	}
	if err := s.db.QueryRow(`PRAGMA foreign_keys`).Scan(&fk); err != nil || fk != 1 {
		t.Fatalf("foreign_keys = %d (err %v), want 1", fk, err)
	}

	// Verify lease_until and lease_token columns are gone.
	colRows, err := s.db.Query(`PRAGMA table_info(outbox)`)
	if err != nil {
		t.Fatal(err)
	}
	defer colRows.Close()
	cols := map[string]bool{}
	for colRows.Next() {
		var cid int
		var name, ctype string
		var notnull, pk int
		var dflt sql.NullString
		if err := colRows.Scan(&cid, &name, &ctype, &notnull, &dflt, &pk); err != nil {
			t.Fatal(err)
		}
		cols[name] = true
	}
	for _, dropped := range []string{"lease_until", "lease_token"} {
		if cols[dropped] {
			t.Fatalf("column %s still exists after migration", dropped)
		}
	}

	// Verify obsolete indexes are gone and v5 indexes exist.
	for _, dropped := range []string{"outbox_lease", "outbox_due", "outbox_group"} {
		var n int
		if err := s.db.QueryRow(`SELECT COUNT(*) FROM sqlite_master WHERE type = 'index' AND name = ?`, dropped).Scan(&n); err != nil {
			t.Fatal(err)
		}
		if n != 0 {
			t.Fatalf("obsolete index %s still exists after migration", dropped)
		}
	}
	for _, idx := range []string{"outbox_active_due", "outbox_active_group", "outbox_event", "outbox_status"} {
		var n int
		if err := s.db.QueryRow(`SELECT COUNT(*) FROM sqlite_master WHERE type = 'index' AND name = ?`, idx).Scan(&n); err != nil {
			t.Fatal(err)
		}
		if n != 1 {
			t.Fatalf("index %s missing after migration", idx)
		}
	}

	// Verify all four rows survived intact.
	outboxRows, err := s.Outbox(ctx, "", 10)
	if err != nil || len(outboxRows) != 4 {
		t.Fatalf("outbox rows after migration = %+v (err %v), want 4", outboxRows, err)
	}
	byStatus := map[string]OutboxRow{}
	for _, r := range outboxRows {
		byStatus[r.Status] = r
	}
	for _, st := range []string{Pending, Delivering, Delivered, Dead} {
		r, ok := byStatus[st]
		if !ok {
			t.Fatalf("missing row with status %s after migration", st)
		}
		if r.Summary != "ev-"+st || r.Args["k"] != "v" || r.Attempts != 1 {
			t.Fatalf("migrated %s row corrupted: %+v", st, r)
		}
	}
	if byStatus[Dead].LastError != "boom" {
		t.Fatalf("dead row last_error = %q, want boom", byStatus[Dead].LastError)
	}
	if byStatus[Delivered].DeliveredAt.IsZero() {
		t.Fatalf("delivered row lost delivered_at: %+v", byStatus[Delivered])
	}
}

func TestCursorPersistsAtomicallyWithSnapshot(t *testing.T) {
	t.Parallel()
	s := open(t, tempDB(t))
	stream := WatchStream("w1")
	insert(t, s, Watch{ID: "w1", Subject: "github.repo:acme/app", ResetKey: "acme/app", Spec: json.RawMessage(`{}`), Origin: OriginAPI, Interval: time.Minute, NextPollAt: t0, CreatedAt: t0})

	// Missing snapshot returns default empty cursor "{}".
	cur, err := s.Cursor(ctx, stream)
	if err != nil || string(cur) != "{}" {
		t.Fatalf("initial cursor = %q, err %v; want {}", cur, err)
	}

	// Apply commits snapshot and cursor atomically.
	u := observe(stream, transition.Observation{"v": 1}, "bot")
	u.WatchID, u.Subject = "w1", "github.repo:acme/app"
	u.Cursor = json.RawMessage(`{"polled":true,"comment_mark":"2026-01-01T00:00:00Z"}`)
	if _, err := s.Apply(ctx, t0, Batch{Updates: []Update{u}, Poll: "w1"}); err != nil {
		t.Fatal(err)
	}
	if cur, err = s.Cursor(ctx, stream); err != nil || string(cur) != string(u.Cursor) {
		t.Fatalf("after commit: cursor = %q, err %v; want %q", cur, err, u.Cursor)
	}

	// Cursor-only change (identical snapshot state) still persists the updated cursor.
	u2 := u
	u2.Cursor = json.RawMessage(`{"polled":true,"comment_mark":"2026-01-01T00:05:00Z"}`)
	if _, err := s.Apply(ctx, t0.Add(time.Minute), Batch{Updates: []Update{u2}, Poll: "w1"}); err != nil {
		t.Fatal(err)
	}
	if cur, err = s.Cursor(ctx, stream); err != nil || string(cur) != string(u2.Cursor) {
		t.Fatalf("after cursor-only update: cursor = %q, err %v; want %q", cur, err, u2.Cursor)
	}

	// Empty Cursor on Update preserves the existing persisted cursor.
	u3 := observe(stream, transition.Observation{"v": 2}, "bot")
	u3.WatchID, u3.Subject = "w1", "github.repo:acme/app"
	if _, err := s.Apply(ctx, t0.Add(2*time.Minute), Batch{Updates: []Update{u3}, Poll: "w1"}); err != nil {
		t.Fatal(err)
	}
	if cur, err = s.Cursor(ctx, stream); err != nil || string(cur) != string(u2.Cursor) {
		t.Fatalf("after nil-cursor update: cursor = %q, err %v; want preserved %q", cur, err, u2.Cursor)
	}

	// Error later in the same batch rolls back both snapshot and cursor.
	u4 := observe(stream, transition.Observation{"v": 3}, "bot")
	u4.WatchID, u4.Subject = "w1", "github.repo:acme/app"
	u4.Cursor = json.RawMessage(`{"polled":true,"comment_mark":"rolled-back"}`)
	failing := Update{
		Stream: "other", Subject: "other",
		Eval: func(transition.Snapshot) (transition.Snapshot, *transition.Transition, error) {
			return transition.Snapshot{}, nil, errors.New("boom")
		},
	}
	if _, err := s.Apply(ctx, t0.Add(3*time.Minute), Batch{Updates: []Update{u4, failing}, Poll: "w1"}); err == nil {
		t.Fatal("batch with failing update succeeded")
	}
	if cur, err = s.Cursor(ctx, stream); err != nil || string(cur) != string(u2.Cursor) {
		t.Fatalf("after rolled-back batch: cursor = %q, err %v; want %q", cur, err, u2.Cursor)
	}
	if events, _ := s.Events(ctx, "github.repo:acme/app", 10); len(events) != 2 {
		t.Fatalf("after rolled-back batch: %d events, want 2", len(events))
	}

	// Invalid cursor JSON fails and rolls back the snapshot update.
	u5 := u4
	u5.Cursor = json.RawMessage(`{not-json`)
	if _, err := s.Apply(ctx, t0.Add(4*time.Minute), Batch{Updates: []Update{u5}, Poll: "w1"}); err == nil {
		t.Fatal("invalid cursor JSON was accepted")
	}
	if cur, err = s.Cursor(ctx, stream); err != nil || string(cur) != string(u2.Cursor) {
		t.Fatalf("after invalid cursor: cursor = %q, err %v; want %q", cur, err, u2.Cursor)
	}
}

func TestUpgradeToV4PreservesWatchAndDefaultsCursorAndFailureState(t *testing.T) {
	t.Parallel()
	for _, fromVersion := range []int{1, 2, 3} {
		t.Run("v"+string(rune('0'+fromVersion))+"-to-v4", func(t *testing.T) {
			path := tempDB(t)
			raw, err := sql.Open("sqlite", path)
			if err != nil {
				t.Fatal(err)
			}
			for i := range fromVersion {
				if _, err := raw.Exec(migrations[i]); err != nil {
					raw.Close()
					t.Fatal(err)
				}
			}
			if _, err := raw.Exec(`PRAGMA user_version = ` + string(rune('0'+fromVersion))); err != nil {
				raw.Close()
				t.Fatal(err)
			}
			if fromVersion >= 3 {
				if _, err := raw.Exec(`
					INSERT INTO watches (id, subject, reset_key, spec, origin, status, interval_ms, next_poll_at, created_at)
					VALUES ('repo', 'github.repo:acme/app', 'acme/app', '{"id":"repo","kind":"github.repo","ref":"acme/app"}', 'config', 'active', 60000, ?, ?)`,
					ms(t0), ms(t0)); err != nil {
					raw.Close()
					t.Fatal(err)
				}
				if _, err := raw.Exec(`
					INSERT INTO snapshots (stream, subject, state, cursor, updated_at)
					VALUES (?, 'github.repo:acme/app', '{"fields":{"issues":{}},"fingerprint":"abc"}', '{"polled":true}', ?)`,
					WatchStream("repo"), ms(t0)); err != nil {
					raw.Close()
					t.Fatal(err)
				}
			} else {
				if _, err := raw.Exec(`
					INSERT INTO watches (id, subject, spec, origin, status, interval_ms, next_poll_at, created_at)
					VALUES ('repo', 'github.repo:acme/app', '{"id":"repo","kind":"github.repo","ref":"acme/app"}', 'config', 'active', 60000, ?, ?)`,
					ms(t0), ms(t0)); err != nil {
					raw.Close()
					t.Fatal(err)
				}
				if _, err := raw.Exec(`
					INSERT INTO snapshots (stream, subject, state, updated_at)
					VALUES (?, 'github.repo:acme/app', '{"fields":{"issues":{}},"fingerprint":"abc"}', ?)`,
					WatchStream("repo"), ms(t0)); err != nil {
					raw.Close()
					t.Fatal(err)
				}
			}
			raw.Close()

			s := open(t, path)
			var version int
			if err := s.db.QueryRow(`PRAGMA user_version`).Scan(&version); err != nil {
				t.Fatal(err)
			}
			if version != len(migrations) {
				t.Fatalf("user_version = %d, want %d", version, len(migrations))
			}
			w, err := s.Watch(ctx, "repo")
			if err != nil {
				t.Fatal(err)
			}
			if w.ResetKey != "acme/app" || w.ConsecutiveFailures != 0 || w.ErrorWoken {
				t.Fatalf("upgraded watch = %+v", w)
			}
			wantCursor := "{}"
			if fromVersion >= 3 {
				wantCursor = `{"polled":true}`
			}
			cur, err := s.Cursor(ctx, WatchStream("repo"))
			if err != nil || string(cur) != wantCursor {
				t.Fatalf("upgraded snapshot cursor = %q, err %v; want %s", cur, err, wantCursor)
			}

			// Reconcile with the same Subject and ResetKey keeps the upgraded snapshot.
			keep := Watch{ID: "repo", Subject: "github.repo:acme/app", ResetKey: "acme/app", Spec: json.RawMessage(`{"opaque":true}`), Interval: time.Minute}
			if err := s.Reconcile(ctx, nil, []Watch{keep}, t0.Add(time.Hour)); err != nil {
				t.Fatal(err)
			}
			var count int
			s.db.QueryRow(`SELECT COUNT(*) FROM snapshots WHERE stream = ?`, WatchStream("repo")).Scan(&count)
			if count != 1 {
				t.Fatalf("reconcile after v%d upgrade dropped the snapshot: count=%d", fromVersion, count)
			}

			// Changing ResetKey while keeping Subject (e.g. redacted URL query change)
			// resets the watch and drops its snapshot without inspecting Spec JSON.
			retarget := Watch{ID: "repo", Subject: "github.repo:acme/app", ResetKey: "acme/other", Spec: json.RawMessage(`{"opaque":true}`), Interval: time.Minute}
			if err := s.Reconcile(ctx, nil, []Watch{retarget}, t0.Add(2*time.Hour)); err != nil {
				t.Fatal(err)
			}
			s.db.QueryRow(`SELECT COUNT(*) FROM snapshots WHERE stream = ?`, WatchStream("repo")).Scan(&count)
			if count != 0 {
				t.Fatalf("retarget via ResetKey kept stale snapshot: count=%d", count)
			}
		})
	}
}

func TestInsertWatchWithBaseline(t *testing.T) {
	t.Parallel()
	s := open(t, tempDB(t))
	emptyPolicy := mustCompilePolicy(transition.PolicyConfig{})
	w := Watch{
		ID: "w1", Subject: "github.repo:a/b", ResetKey: "a/b", Spec: json.RawMessage(`{}`), Origin: OriginAPI,
		Interval: time.Minute, NextPollAt: t0.Add(time.Minute), LastPollAt: t0, CreatedAt: t0,
	}
	wantCursor := json.RawMessage(`{"polled":true,"comment_mark":"2026-01-01T00:00:00Z"}`)
	initial := &Update{
		Stream: WatchStream("w1"), Subject: w.Subject, WatchID: "w1", Targets: []string{"bot"}, Cursor: wantCursor,
		Eval: func(prev transition.Snapshot) (transition.Snapshot, *transition.Transition, error) {
			return transition.Evaluate(prev, transition.Observation{"state": "open"}, emptyPolicy, t0)
		},
	}
	ok, applied, err := s.InsertWatchWithBaseline(ctx, w, t0, initial)
	if err != nil || !ok || !applied.Active || applied.Transitions != 0 {
		t.Fatalf("baseline insert: ok=%v applied=%+v err=%v", ok, applied, err)
	}
	if stored, err := s.Watch(ctx, "w1"); err != nil || stored.ResetKey != "a/b" {
		t.Fatalf("stored watch = %+v, err %v", stored, err)
	}
	if cur, err := s.Cursor(ctx, WatchStream("w1")); err != nil || string(cur) != string(wantCursor) {
		t.Fatalf("initial cursor = %q, err %v; want %q", cur, err, wantCursor)
	}
	// Colliding ID must be a no-op.
	if ok, _, err := s.InsertWatchWithBaseline(ctx, w, t0, initial); err != nil || ok {
		t.Fatalf("duplicate id insert: ok=%v err=%v", ok, err)
	}
	// A second watch already at a terminal state completes atomically and queues one initial wake.
	w2 := w
	w2.ID = "w2"
	termPolicy := mustCompilePolicy(transition.PolicyConfig{AutoComplete: transition.Match{"state": {In: []string{"merged"}}}})
	term := &Update{
		Stream: WatchStream("w2"), Subject: w2.Subject, WatchID: "w2", Targets: []string{"bot"},
		Eval: func(prev transition.Snapshot) (transition.Snapshot, *transition.Transition, error) {
			return transition.Evaluate(prev, transition.Observation{"state": "merged"}, termPolicy, t0)
		},
	}
	ok, applied, err = s.InsertWatchWithBaseline(ctx, w2, t0, term)
	if err != nil || !ok || applied.Active || applied.Transitions != 1 {
		t.Fatalf("terminal baseline insert: ok=%v applied=%+v err=%v", ok, applied, err)
	}
	stored, err := s.Watch(ctx, "w2")
	if err != nil || stored.Status != Completed || !stored.LastPollAt.Equal(t0) {
		t.Fatalf("stored terminal watch = %+v, err %v", stored, err)
	}
	if rows, _ := s.Outbox(ctx, "", 10); len(rows) != 1 {
		t.Fatalf("outbox rows = %d, want 1", len(rows))
	}
}

func TestRecordPollFailurePermanentTransientAndRecovery(t *testing.T) {
	t.Parallel()
	s := open(t, tempDB(t))
	clock := t0
	s.SetNow(func() time.Time { return clock })
	emptyPolicy := mustCompilePolicy(transition.PolicyConfig{})
	backoff := func(interval time.Duration, failures int) time.Duration {
		return interval << min(failures, 6)
	}

	// Permanent failure wakes once, backs off, preserves last known snapshot state,
	// and resets after a healthy poll.
	insert(t, s, Watch{ID: "perm", Subject: "github.pr:a/b#1", Spec: json.RawMessage(`{}`), Origin: OriginAPI, Interval: time.Minute, NextPollAt: t0, CreatedAt: t0})
	if _, err := s.Apply(ctx, t0, Batch{
		Poll: "perm",
		Updates: []Update{{
			Stream: WatchStream("perm"), Subject: "github.pr:a/b#1", WatchID: "perm", Targets: []string{"bot"},
			Eval: func(prev transition.Snapshot) (transition.Snapshot, *transition.Transition, error) {
				return transition.Evaluate(prev, transition.Observation{"state": "open"}, emptyPolicy, t0)
			},
		}},
	}); err != nil {
		t.Fatal(err)
	}
	emitted, err := s.RecordPollFailure(ctx, PollFailure{
		WatchID: "perm", Subject: "github.pr:a/b#1", Started: t0, ErrMsg: "GET x: 404 Not Found",
		Permanent: true, Threshold: 5, Backoff: backoff, Targets: []string{"bot"}, Args: map[string]string{"to": "me"},
	})
	if err != nil || !emitted {
		t.Fatalf("first permanent failure: emitted=%v err=%v", emitted, err)
	}
	w, _ := s.Watch(ctx, "perm")
	if w.ConsecutiveFailures != 1 || !w.ErrorWoken || !w.NextPollAt.Equal(t0.Add(2*time.Minute)) {
		t.Fatalf("after first permanent failure: %+v", w)
	}
	// Error event carries the watch's last known snapshot fields.
	evs, _ := s.Events(ctx, "github.pr:a/b#1", 10)
	var errTr transition.Transition
	if len(evs) != 1 || json.Unmarshal(evs[0].Transition, &errTr) != nil || errTr.State["state"] != "open" {
		t.Fatalf("permanent error event did not preserve last snapshot state: events=%+v tr=%+v", evs, errTr)
	}
	// Second permanent failure does NOT wake again and doubles backoff.
	t1 := t0.Add(2 * time.Minute)
	clock = t1
	emitted, err = s.RecordPollFailure(ctx, PollFailure{
		WatchID: "perm", Subject: "github.pr:a/b#1", Started: t1, ErrMsg: "GET x: 404 Not Found",
		Permanent: true, Threshold: 5, Backoff: backoff, Targets: []string{"bot"},
	})
	if err != nil || emitted {
		t.Fatalf("second permanent failure: emitted=%v err=%v", emitted, err)
	}
	w, _ = s.Watch(ctx, "perm")
	if w.ConsecutiveFailures != 2 || !w.ErrorWoken || !w.NextPollAt.Equal(t1.Add(4*time.Minute)) {
		t.Fatalf("after second permanent failure: %+v", w)
	}
	// Successful poll resets failure state.
	t2 := t1.Add(4 * time.Minute)
	clock = t2
	if _, err := s.Apply(ctx, t2, Batch{Poll: "perm"}); err != nil {
		t.Fatal(err)
	}
	w, _ = s.Watch(ctx, "perm")
	if w.ConsecutiveFailures != 0 || w.ErrorWoken || w.LastError != "" {
		t.Fatalf("after recovery: %+v", w)
	}
	// A future distinct outage emits one error wake again.
	t3 := t2.Add(time.Minute)
	clock = t3
	emitted, err = s.RecordPollFailure(ctx, PollFailure{
		WatchID: "perm", Subject: "github.pr:a/b#1", Started: t3, ErrMsg: "GET x: 410 Gone",
		Permanent: true, Threshold: 5, Backoff: backoff, Targets: []string{"bot"},
	})
	if err != nil || !emitted {
		t.Fatalf("post-recovery permanent failure: emitted=%v err=%v", emitted, err)
	}
	evs, _ = s.Events(ctx, "github.pr:a/b#1", 10)
	if len(evs) != 2 || evs[0].Kind != string(transition.Error) || evs[1].Kind != string(transition.Error) {
		t.Fatalf("events = %+v, want 2 error events", evs)
	}

	// Transient failures hold normal 1x interval for attempts 1..4, wake on
	// attempt 5 with 2x backoff, and double to 4x on attempt 6.
	insert(t, s, Watch{ID: "trans", Subject: "http.json:http://x", Spec: json.RawMessage(`{}`), Origin: OriginAPI, Interval: time.Minute, NextPollAt: t0, CreatedAt: t0})
	wantDelays := []time.Duration{
		time.Minute,     // attempt 1: normal interval
		time.Minute,     // attempt 2: normal interval
		time.Minute,     // attempt 3: normal interval
		time.Minute,     // attempt 4: normal interval
		2 * time.Minute, // attempt 5: wake fires, backoff step 1
		4 * time.Minute, // attempt 6: backoff step 2
	}
	at := t0
	for i, wantDelay := range wantDelays {
		attempt := i + 1
		clock = at
		if due, err := s.ClaimDuePolls(ctx, at); err != nil || len(due) != 1 {
			t.Fatalf("attempt %d claimed %d polls (err %v), want 1", attempt, len(due), err)
		}
		emitted, err := s.RecordPollFailure(ctx, PollFailure{
			WatchID: "trans", Subject: "http.json:http://x", Started: at, ErrMsg: "GET http://x: 500 error",
			Permanent: false, Threshold: 5, Backoff: backoff, Targets: []string{"bot"},
		})
		if err != nil {
			t.Fatal(err)
		}
		if want := (attempt == 5); emitted != want {
			t.Fatalf("transient attempt %d: emitted=%v, want %v", attempt, emitted, want)
		}
		tw, _ := s.Watch(ctx, "trans")
		if got := tw.NextPollAt.Sub(at); got != wantDelay {
			t.Fatalf("transient attempt %d: next poll delay = %s, want %s", attempt, got, wantDelay)
		}
		at = tw.NextPollAt
	}
	evs, _ = s.Events(ctx, "http.json:http://x", 10)
	if len(evs) != 1 || evs[0].Kind != string(transition.Error) {
		t.Fatalf("transient events = %+v, want 1 error event", evs)
	}
}

// openV7 creates a version 7 database. The caller closes it.
func openV7(t *testing.T, path string) (raw *sql.DB, exec func(query string, args ...any)) {
	t.Helper()
	raw, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	exec = func(query string, args ...any) {
		t.Helper()
		if _, err := raw.Exec(query, args...); err != nil {
			raw.Close()
			t.Fatal(err)
		}
	}
	for _, m := range migrations[:7] {
		exec(m)
	}
	exec(`PRAGMA user_version = 7`)
	return raw, exec
}

// A config watch that expired while held is still held when a later deadline
// revives it after the upgrade.
func TestMigrationKeepsV7HoldsOfExpiredWatches(t *testing.T) {
	t.Parallel()
	path := tempDB(t)
	raw, exec := openV7(t, path)
	one, two := t0.Add(time.Hour), t0.Add(2*time.Hour)
	var watches []Watch
	for _, w := range []struct {
		id, lastErr string
		woken       int
	}{
		{id: "backing off", lastErr: "GET http://x: 404 not found", woken: 1},
		{id: "healthy"},
		{id: "limited", lastErr: "rate limited until 2026-01-01T02:00:00Z"},
	} {
		exec(`INSERT INTO watches (id, subject, spec, origin, status, interval_ms, expires_at, next_poll_at, last_poll_at, last_error, consecutive_failures, error_woken, created_at)
			VALUES (?1, ?1, '{}', 'config', 'expired', 3600000, ?2, ?3, ?4, ?5, ?6, ?6, ?4)`, w.id, ms(one), ms(two), ms(t0), w.lastErr, w.woken)
		watches = append(watches, Watch{ID: w.id, Subject: w.id, Spec: json.RawMessage(`{}`), Interval: time.Hour, ExpiresAt: t0.Add(24 * time.Hour)})
	}
	raw.Close()

	s := open(t, path)
	if err := s.Reconcile(ctx, nil, watches, one); err != nil {
		t.Fatal(err)
	}
	claimed := func(at time.Time) (ids []string) {
		due, err := s.ClaimDuePolls(ctx, at)
		if err != nil {
			t.Fatal(err)
		}
		for _, w := range due {
			ids = append(ids, w.ID)
		}
		return ids
	}
	if got := claimed(one); !slices.Equal(got, []string{"healthy"}) {
		t.Errorf("claimed %q at 01:00, want only the healthy watch: the others are held until 02:00", got)
	}
	for _, id := range []string{"backing off", "limited"} {
		if w, err := s.Watch(ctx, id); err != nil || w.Status != Active || !w.HoldUntil.Equal(two) {
			t.Errorf("%s: %s, held until %v (err %v), want active and held until %v", id, w.Status, w.HoldUntil, err, two)
		}
	}
	if got := claimed(two); !slices.Equal(got, []string{"backing off", "healthy", "limited"}) {
		t.Errorf("claimed %q at 02:00, want all three", got)
	}
}

// Version 7 kept a rate limit or backoff only in next_poll_at. A fold must not
// cut one short after the upgrade.
func TestMigrationKeepsV7Holds(t *testing.T) {
	t.Parallel()
	path := tempDB(t)
	raw, exec := openV7(t, path)
	// What version 7 leaves after each poll, with the next one an hour away.
	next := t0.Add(time.Hour)
	for _, w := range []struct {
		id, lastErr     string
		failures, woken int
	}{
		{id: "healthy"},
		{id: "transient", lastErr: "GET http://x: 502 bad gateway", failures: 2},
		{id: "limited", lastErr: "rate limited until 2026-06-01T13:00:00Z"},
		{id: "limited in an outage", lastErr: "rate limited until 2026-06-01T13:00:00Z", failures: 2},
		{id: "backing off", lastErr: "GET http://x: 404 not found", failures: 1, woken: 1},
	} {
		exec(`INSERT INTO watches (id, subject, spec, origin, status, interval_ms, next_poll_at, last_poll_at, last_error, consecutive_failures, error_woken, created_at)
			VALUES (?, ?, '{}', 'api', 'active', 3600000, ?, ?, ?, ?, ?, ?)`, w.id, w.id, ms(next), ms(t0), w.lastErr, w.failures, w.woken, ms(t0))
	}
	raw.Close()

	s := open(t, path)
	s.SetNow(func() time.Time { return t0 })
	for id, want := range map[string]int{"healthy": 1, "transient": 1, "limited": 0, "limited in an outage": 0, "backing off": 0} {
		fold := observe(RouteStream("r", id), transition.Observation{"v": 1}, "bot")
		fold.Subject, fold.Route, fold.Fold = id, "r", true
		got, err := s.Apply(ctx, t0, Batch{Updates: []Update{fold}})
		if err != nil || got.Nudged != want {
			t.Errorf("%s: a fold nudged %d watches (err %v), want %d", id, got.Nudged, err, want)
		}
	}
}

func TestOpenMigratesV4ToV5PreservingRows(t *testing.T) {
	t.Parallel()
	path := tempDB(t)
	raw, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := raw.Exec(`PRAGMA foreign_keys = ON`); err != nil {
		raw.Close()
		t.Fatal(err)
	}
	for i := range 4 {
		if _, err := raw.Exec(migrations[i]); err != nil {
			raw.Close()
			t.Fatal(err)
		}
	}
	if _, err := raw.Exec(`PRAGMA user_version = 4`); err != nil {
		raw.Close()
		t.Fatal(err)
	}
	if _, err := raw.Exec(`
		INSERT INTO watches (id, subject, reset_key, spec, origin, status, interval_ms, next_poll_at, created_at, consecutive_failures, error_woken)
		VALUES ('w1', 'github.pr:a/b#1', 'a/b#1', '{"id":"w1"}', 'api', 'active', 60000, 100, 100, 2, 1)`); err != nil {
		raw.Close()
		t.Fatal(err)
	}
	for i, st := range []string{Pending, Delivering, Delivered, Dead} {
		id := i + 1
		stream := "s-" + st
		if _, err := raw.Exec(`INSERT INTO events (id, stream, subject, kind, summary, transition, created_at) VALUES (?, ?, 'sub', 'substantive', ?, '{"kind":"substantive","state":{}}', 100)`,
			id, stream, "ev-"+st); err != nil {
			raw.Close()
			t.Fatal(err)
		}
		lastErr, deliveredAt := "", int64(0)
		if st == Dead {
			lastErr = "boom"
		}
		if st == Delivered {
			deliveredAt = 200
		}
		if _, err := raw.Exec(`INSERT INTO outbox (id, event_id, stream, target, args, status, attempts, next_attempt_at, last_error, created_at, delivered_at)
			VALUES (?, ?, ?, 'bot', '{"k":"v"}', ?, 1, 150, ?, 100, ?)`,
			id, id, stream, st, lastErr, deliveredAt); err != nil {
			raw.Close()
			t.Fatal(err)
		}
	}
	if err := raw.Close(); err != nil {
		t.Fatal(err)
	}

	s := open(t, path)

	var version, fk int
	if err := s.db.QueryRow(`PRAGMA user_version`).Scan(&version); err != nil {
		t.Fatal(err)
	}
	if version != len(migrations) {
		t.Fatalf("user_version = %d, want %d", version, len(migrations))
	}
	if err := s.db.QueryRow(`PRAGMA foreign_keys`).Scan(&fk); err != nil || fk != 1 {
		t.Fatalf("foreign_keys = %d (err %v), want 1", fk, err)
	}
	for _, dropped := range []string{"outbox_due", "outbox_group"} {
		var n int
		if err := s.db.QueryRow(`SELECT COUNT(*) FROM sqlite_master WHERE type = 'index' AND name = ?`, dropped).Scan(&n); err != nil {
			t.Fatal(err)
		}
		if n != 0 {
			t.Fatalf("index %s still exists after migration 5", dropped)
		}
	}
	for _, idx := range []string{"outbox_active_due", "outbox_active_group", "outbox_event", "outbox_status"} {
		var n int
		if err := s.db.QueryRow(`SELECT COUNT(*) FROM sqlite_master WHERE type = 'index' AND name = ?`, idx).Scan(&n); err != nil {
			t.Fatal(err)
		}
		if n != 1 {
			t.Fatalf("index %s missing after migration 5", idx)
		}
	}
	if w, err := s.Watch(ctx, "w1"); err != nil || w.ResetKey != "a/b#1" || w.ConsecutiveFailures != 2 || !w.ErrorWoken {
		t.Fatalf("migrated watch = %+v (err %v)", w, err)
	}
	// Verify Claim finds the migrated pending row through the new partial indexes.
	c, err := s.Claim(ctx, "bot", fromMS(200), false)
	if err != nil || c == nil || len(c.Rows) != 1 || c.Stream != "s-pending" {
		t.Fatalf("claim after v4->v5 migration = %+v (err %v), want s-pending", c, err)
	}
}

func TestOpenHandlesSpecialPathCharacters(t *testing.T) {
	t.Parallel()
	dir := filepath.Join(t.TempDir(), "dir with spaces")
	path := filepath.Join(dir, "rouse?v=1#test%20db.db")

	s := open(t, path)
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("expected db file at literal path %q: %v", path, err)
	}

	var fk int
	if err := s.db.QueryRow(`PRAGMA foreign_keys`).Scan(&fk); err != nil || fk != 1 {
		t.Fatalf("foreign_keys = %d (err %v), want 1", fk, err)
	}
	var jm string
	if err := s.db.QueryRow(`PRAGMA journal_mode`).Scan(&jm); err != nil || jm != "wal" {
		t.Fatalf("journal_mode = %q (err %v), want wal", jm, err)
	}

	if _, err := s.Apply(ctx, t0, Batch{Updates: []Update{observe("a", transition.Observation{"v": 1}, "bot")}}); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	s = open(t, path)
	events, err := s.Events(ctx, "", 10)
	if err != nil || len(events) != 1 {
		t.Fatalf("after reopen of special path: %d events, err %v", len(events), err)
	}
}

func TestOpenMemoryDatabase(t *testing.T) {
	t.Parallel()
	s := open(t, ":memory:")
	const workers = 8
	const perWorker = 10
	var wg sync.WaitGroup
	errCh := make(chan error, workers*perWorker)
	for g := range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range perWorker {
				stream := fmt.Sprintf("mem-%d-%d", g, i)
				if _, err := s.Apply(ctx, t0, Batch{Updates: []Update{observe(stream, transition.Observation{"v": i}, "bot")}}); err != nil {
					errCh <- err
					return
				}
				if _, err := s.Counts(ctx); err != nil {
					errCh <- err
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent :memory: error: %v", err)
	}
	events, err := s.Events(ctx, "", workers*perWorker+10)
	if err != nil || len(events) != workers*perWorker {
		t.Fatalf(":memory: events = %d (err %v), want %d", len(events), err, workers*perWorker)
	}
}

func TestPruneHistory(t *testing.T) {
	t.Parallel()
	s := open(t, tempDB(t))
	cutoff := t0.Add(30 * 24 * time.Hour)
	oldTime := cutoff.Add(-time.Hour)
	newTime := cutoff.Add(time.Hour)

	// 1. Aged delivered row -> should be pruned along with its event.
	enqueue(t, s, "old-delivered", 1, oldTime)
	c, err := s.Claim(ctx, "bot", oldTime, false)
	if err != nil || c == nil {
		t.Fatalf("claim old-delivered: %+v %v", c, err)
	}
	if err := s.Delivered(ctx, c, oldTime.Add(time.Minute)); err != nil {
		t.Fatal(err)
	}

	// 2. Created before cutoff, delivered AFTER cutoff -> kept along with its event.
	enqueue(t, s, "recently-delivered", 1, oldTime)
	c, err = s.Claim(ctx, "bot", newTime, false)
	if err != nil || c == nil {
		t.Fatalf("claim recently-delivered: %+v %v", c, err)
	}
	if err := s.Delivered(ctx, c, newTime); err != nil {
		t.Fatal(err)
	}

	// 3. Aged dead row (both created_at and death next_attempt_at before cutoff) -> pruned along with its event.
	enqueue(t, s, "old-dead", 1, oldTime)
	c, err = s.Claim(ctx, "bot", oldTime, false)
	if err != nil || c == nil {
		t.Fatalf("claim old-dead: %+v %v", c, err)
	}
	s.SetNow(func() time.Time { return oldTime.Add(time.Minute) })
	if err := s.Failed(ctx, c, newTime.Add(time.Hour), 1, time.Time{}, "boom"); err != nil {
		t.Fatal(err)
	}

	// 4. Created before cutoff, died AFTER cutoff (retried across cutoff) -> kept along with its event.
	enqueue(t, s, "recently-dead", 1, oldTime)
	c, err = s.Claim(ctx, "bot", newTime, false)
	if err != nil || c == nil {
		t.Fatalf("claim recently-dead: %+v %v", c, err)
	}
	s.SetNow(func() time.Time { return newTime })
	if err := s.Failed(ctx, c, newTime.Add(time.Hour), 1, time.Time{}, "boom"); err != nil {
		t.Fatal(err)
	}

	// 5. Dead row at exact cutoff -> kept along with its event.
	enqueue(t, s, "at-cutoff-dead", 1, oldTime)
	c, err = s.Claim(ctx, "bot", cutoff, false)
	if err != nil || c == nil {
		t.Fatalf("claim at-cutoff-dead: %+v %v", c, err)
	}
	s.SetNow(func() time.Time { return cutoff })
	if err := s.Failed(ctx, c, newTime.Add(time.Hour), 1, time.Time{}, "boom"); err != nil {
		t.Fatal(err)
	}
	s.SetNow(nil)

	// 6. Aged pending row -> NEVER pruned, event kept.
	enqueue(t, s, "old-pending", 1, oldTime)

	// 7. Aged delivering row -> NEVER pruned, event kept.
	enqueue(t, s, "old-delivering", 1, oldTime)
	if c, err := s.Claim(ctx, "bot", oldTime, false); err != nil || c == nil || c.Stream != "old-pending" {
		t.Fatalf("expected old-pending first: %+v %v", c, err)
	} else {
		cDel, err := s.Claim(ctx, "bot", oldTime, false)
		if err != nil || cDel == nil || cDel.Stream != "old-delivering" {
			t.Fatalf("expected old-delivering second: %+v %v", cDel, err)
		}
		if err := s.Release(ctx, c, oldTime); err != nil {
			t.Fatal(err)
		}
	}

	// 8. Aged multi-target event: target "done" delivered old, target "keep" still pending.
	// The "done" outbox row is pruned, "keep" stays pending, and the shared event stays intact.
	enqueueFor(t, s, "shared-event", []string{"done", "keep"}, 1, oldTime)
	cDone, err := s.Claim(ctx, "done", oldTime, false)
	if err != nil || cDone == nil {
		t.Fatalf("claim done: %+v %v", cDone, err)
	}
	if err := s.Delivered(ctx, cDone, oldTime.Add(time.Minute)); err != nil {
		t.Fatal(err)
	}

	// 9. Aged event with zero outbox rows -> pruned. Recent event with zero outbox rows -> kept.
	if _, err := s.Apply(ctx, oldTime, Batch{Updates: []Update{observe("no-targets-old", transition.Observation{"v": 1})}}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Apply(ctx, newTime, Batch{Updates: []Update{observe("no-targets-new", transition.Observation{"v": 1})}}); err != nil {
		t.Fatal(err)
	}

	st, err := s.PruneHistory(ctx, cutoff)
	if err != nil {
		t.Fatalf("PruneHistory: %v", err)
	}
	// Pruned outbox rows: old-delivered, old-dead, shared-event(done) = 3.
	// Pruned events: old-delivered, old-dead, no-targets-old = 3.
	if st.Outbox != 3 || st.Events != 3 {
		t.Fatalf("PruneHistory deleted %+v, want 3 outbox, 3 events", st)
	}

	remainingOutbox, err := s.Outbox(ctx, "", 50)
	if err != nil {
		t.Fatal(err)
	}
	gotOutbox := map[string]string{}
	for _, r := range remainingOutbox {
		gotOutbox[r.Subject+":"+r.Target] = r.Status
	}
	wantOutbox := map[string]string{
		"recently-delivered:bot": Delivered,
		"recently-dead:bot":      Dead,
		"at-cutoff-dead:bot":     Dead,
		"old-pending:bot":        Pending,
		"old-delivering:bot":     Delivering,
		"shared-event:keep":      Pending,
	}
	if len(gotOutbox) != len(wantOutbox) {
		t.Fatalf("remaining outbox = %v, want %v", gotOutbox, wantOutbox)
	}
	for k, want := range wantOutbox {
		if gotOutbox[k] != want {
			t.Fatalf("outbox[%s] = %q, want %q", k, gotOutbox[k], want)
		}
	}

	remainingEvents, err := s.Events(ctx, "", 50)
	if err != nil {
		t.Fatal(err)
	}
	gotEvents := map[string]bool{}
	for _, e := range remainingEvents {
		gotEvents[e.Subject] = true
	}
	for _, want := range []string{"recently-delivered", "recently-dead", "at-cutoff-dead", "old-pending", "old-delivering", "shared-event", "no-targets-new"} {
		if !gotEvents[want] {
			t.Fatalf("missing expected remaining event %q; got %v", want, gotEvents)
		}
	}
	if len(gotEvents) != 7 {
		t.Fatalf("remaining events = %v, want 7", gotEvents)
	}

	// Second prune at the same cutoff is a no-op.
	if st2, err := s.PruneHistory(ctx, cutoff); err != nil || st2 != (PruneStats{}) {
		t.Fatalf("second PruneHistory = (%+v, %v), want zero", st2, err)
	}

	if err := s.Optimize(ctx); err != nil {
		t.Fatalf("Optimize: %v", err)
	}
}

func TestPruneHistoryBatchesLargeBacklog(t *testing.T) {
	t.Parallel()
	s := open(t, tempDB(t))
	const total = 2300
	const active = 3
	oldMS := ms(t0)
	cutoff := t0.Add(time.Hour)

	if _, err := s.db.Exec(`
		WITH RECURSIVE seq(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM seq WHERE i < ?)
		INSERT INTO events (id, stream, subject, kind, summary, transition, created_at)
		SELECT i, 's', 's', 'substantive', 'v' || i, '{"kind":"substantive","state":{}}', ? FROM seq`, total+active, oldMS); err != nil {
		t.Fatal(err)
	}
	if _, err := s.db.Exec(`
		INSERT INTO outbox (event_id, stream, target, status, next_attempt_at, created_at, delivered_at)
		SELECT id, 's', 'bot',
			CASE WHEN id <= ? THEN 'delivered' ELSE 'pending' END,
			?, ?,
			CASE WHEN id <= ? THEN ? ELSE 0 END
		FROM events`, total, oldMS, oldMS, total, oldMS); err != nil {
		t.Fatal(err)
	}

	st, err := s.PruneHistory(ctx, cutoff)
	if err != nil {
		t.Fatalf("PruneHistory: %v", err)
	}
	if st.Outbox != total || st.Events != total {
		t.Fatalf("PruneHistory = %+v, want (%d, %d)", st, total, total)
	}
	counts, err := s.Counts(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if counts.Outbox[Pending] != active || counts.Outbox[Delivered] != 0 || counts.Events != active {
		t.Fatalf("counts after prune = %+v, want %d pending and %d events", counts, active, active)
	}
}

func TestPruneHistoryDoesNotStarveConcurrentWriters(t *testing.T) {
	t.Parallel()
	s := open(t, tempDB(t))
	const aged = 25000
	oldMS := ms(t0)
	cutoff := t0.Add(time.Hour)
	freshTime := t0.Add(2 * time.Hour)

	if _, err := s.db.Exec(`
		WITH RECURSIVE seq(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM seq WHERE i < ?)
		INSERT INTO events (id, stream, subject, kind, summary, transition, created_at)
		SELECT i, 'aged', 'aged', 'substantive', 'v' || i, '{"kind":"substantive","state":{}}', ? FROM seq`, aged, oldMS); err != nil {
		t.Fatal(err)
	}
	if _, err := s.db.Exec(`
		INSERT INTO outbox (event_id, stream, target, status, next_attempt_at, created_at, delivered_at)
		SELECT id, 'aged', 'bot', 'delivered', ?, ?, ? FROM events`, oldMS, oldMS, oldMS); err != nil {
		t.Fatal(err)
	}

	pruneDone := make(chan struct{})
	var pruneStats PruneStats
	var pruneErr error
	go func() {
		defer close(pruneDone)
		pruneStats, pruneErr = s.PruneHistory(ctx, cutoff)
	}()

	const writers = 3
	var applied atomic.Int64
	errCh := make(chan error, writers)
	var wg sync.WaitGroup
	for w := range writers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; ; i++ {
				select {
				case <-pruneDone:
					if i >= 5 {
						return
					}
				default:
				}
				stream := fmt.Sprintf("live-%d", w)
				val := i + 1
				_, err := s.Apply(ctx, freshTime, Batch{Updates: []Update{{
					Stream: stream, Subject: stream, Targets: []string{"bot"},
					Eval: func(prev transition.Snapshot) (transition.Snapshot, *transition.Transition, error) {
						return transition.Evaluate(prev, transition.Observation{"v": val}, statusPolicy, freshTime)
					},
				}}})
				if err != nil {
					errCh <- fmt.Errorf("writer %d iter %d: %w", w, i, err)
					return
				}
				applied.Add(1)
			}
		}()
	}

	<-pruneDone
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent Apply failed during PruneHistory: %v", err)
	}
	if pruneErr != nil {
		t.Fatalf("PruneHistory: %v", pruneErr)
	}
	if pruneStats.Outbox != aged || pruneStats.Events != aged {
		t.Fatalf("PruneHistory = %+v, want (%d, %d)", pruneStats, aged, aged)
	}
	wantLive := int(applied.Load())
	if wantLive < writers*5 {
		t.Fatalf("concurrent writers made too little progress: %d applies", wantLive)
	}
	counts, err := s.Counts(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if counts.Outbox[Delivered] != 0 || counts.Outbox[Pending] != wantLive || counts.Events != wantLive {
		t.Fatalf("counts = %+v, want 0 delivered, %d pending, %d events", counts, wantLive, wantLive)
	}
}

func TestReconcileStaggersFreshWatches(t *testing.T) {
	t.Parallel()
	s := open(t, tempDB(t))
	const interval = 5 * time.Minute
	watches := make([]Watch, 4)
	for i := range watches {
		watches[i] = Watch{
			ID:       fmt.Sprintf("repo-%d", i),
			Subject:  fmt.Sprintf("github.repo:acme/r%d", i),
			ResetKey: fmt.Sprintf("acme/r%d", i),
			Spec:     json.RawMessage(`{}`),
			Interval: interval,
		}
	}
	if err := s.Reconcile(ctx, nil, watches, t0); err != nil {
		t.Fatal(err)
	}
	for i, want := range []time.Duration{0, 75 * time.Second, 150 * time.Second, 225 * time.Second} {
		w, err := s.Watch(ctx, watches[i].ID)
		if err != nil {
			t.Fatal(err)
		}
		if got := w.NextPollAt.Sub(t0); got != want {
			t.Fatalf("watch %s lockstep on reconcile: next_poll_at offset = %s, want %s", w.ID, got, want)
		}
	}

	// Re-reconciling unchanged watches preserves their staggered schedules, and
	// a single newly added watch starts immediately at now.
	extra := Watch{ID: "repo-4", Subject: "github.repo:acme/r4", ResetKey: "acme/r4", Spec: json.RawMessage(`{}`), Interval: interval}
	later := t0.Add(10 * time.Second)
	if err := s.Reconcile(ctx, nil, append(watches, extra), later); err != nil {
		t.Fatal(err)
	}
	if w, _ := s.Watch(ctx, "repo-1"); !w.NextPollAt.Equal(t0.Add(75 * time.Second)) {
		t.Fatalf("reconcile reset existing watch schedule: got %v, want %v", w.NextPollAt, t0.Add(75*time.Second))
	}
	if w, _ := s.Watch(ctx, "repo-4"); !w.NextPollAt.Equal(later) {
		t.Fatalf("single new watch delayed: got %v, want %v", w.NextPollAt, later)
	}
}

func TestClaimDuePollsBreaksLockstep(t *testing.T) {
	t.Parallel()
	s := open(t, tempDB(t))
	const interval = 5 * time.Minute
	for _, id := range []string{"w-d", "w-b", "w-a", "w-c"} {
		insert(t, s, Watch{
			ID:         id,
			Subject:    "github.repo:acme/" + id,
			Spec:       json.RawMessage(`{}`),
			Origin:     OriginConfig,
			Interval:   interval,
			NextPollAt: t0,
			CreatedAt:  t0,
		})
	}

	due, err := s.ClaimDuePolls(ctx, t0)
	if err != nil || len(due) != 4 {
		t.Fatalf("ClaimDuePolls = %d, err %v", len(due), err)
	}
	wantOrder := []string{"w-a", "w-b", "w-c", "w-d"}
	wantOffsets := []time.Duration{
		interval,
		interval + 75*time.Second,
		interval + 150*time.Second,
		interval + 225*time.Second,
	}
	for i, id := range wantOrder {
		if due[i].ID != id {
			t.Fatalf("due[%d] = %s, want %s", i, due[i].ID, id)
		}
		w, err := s.Watch(ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		if got := w.NextPollAt.Sub(t0); got != wantOffsets[i] {
			t.Fatalf("watch %s still in lockstep after claim: next_poll_at offset = %s, want %s", id, got, wantOffsets[i])
		}
	}

	// Next cycle: each watch is claimed alone at its staggered slot and advances
	// by its exact configured interval without further drift.
	for i, id := range wantOrder {
		at := t0.Add(wantOffsets[i])
		nextDue, err := s.ClaimDuePolls(ctx, at)
		if err != nil || len(nextDue) != 1 || nextDue[0].ID != id {
			t.Fatalf("at %v: ClaimDuePolls = %+v (err %v), want single %s", at, nextDue, err, id)
		}
		w, _ := s.Watch(ctx, id)
		if got := w.NextPollAt.Sub(at); got != interval {
			t.Fatalf("single claim drifted for %s: delta = %s, want %s", id, got, interval)
		}
	}
}

func TestMixedIntervalReconcileAndClaimDoNotStretch(t *testing.T) {
	t.Parallel()
	const (
		fastInt = 30 * time.Second
		slowInt = 6 * time.Hour
		repoInt = 5 * time.Minute
	)

	t.Run("reconcile", func(t *testing.T) {
		s := open(t, tempDB(t))
		watches := []Watch{
			{ID: "fast", Subject: "http.json:http://fast", ResetKey: "http://fast", Spec: json.RawMessage(`{}`), Interval: fastInt},
			{ID: "slow", Subject: "http.json:http://slow", ResetKey: "http://slow", Spec: json.RawMessage(`{}`), Interval: slowInt},
			{ID: "repo-a", Subject: "github.repo:acme/a", ResetKey: "acme/a", Spec: json.RawMessage(`{}`), Interval: repoInt},
			{ID: "repo-b", Subject: "github.repo:acme/b", ResetKey: "acme/b", Spec: json.RawMessage(`{}`), Interval: repoInt},
		}
		if err := s.Reconcile(ctx, nil, watches, t0); err != nil {
			t.Fatal(err)
		}

		// Solo intervals (30s and 6h) start immediately at t0 without stretching
		// each other; the 2-watch 5m cohort still staggers cleanly.
		for _, tc := range []struct {
			id   string
			want time.Duration
		}{
			{"fast", 0},
			{"slow", 0},
			{"repo-a", 0},
			{"repo-b", 150 * time.Second},
		} {
			w, err := s.Watch(ctx, tc.id)
			if err != nil {
				t.Fatal(err)
			}
			if got := w.NextPollAt.Sub(t0); got != tc.want {
				t.Fatalf("reconcile %s: offset = %s, want %s", tc.id, got, tc.want)
			}
		}
	})

	t.Run("claimMixedInterval", func(t *testing.T) {
		// Simulate ticks where fast (30s) and slow (6h) repeatedly collide at 0h,
		// 6h, and 12h: slow must stay on exact 0/6/12h cadence (never 0/9/18h).
		// In memory: nothing here needs 2161 commits to reach the disk.
		s := open(t, ":memory:")
		for _, w := range []Watch{
			{ID: "fast", Subject: "http.json:http://fast", Spec: json.RawMessage(`{}`), Origin: OriginConfig, Interval: fastInt, NextPollAt: t0, CreatedAt: t0},
			{ID: "slow", Subject: "http.json:http://slow", Spec: json.RawMessage(`{}`), Origin: OriginConfig, Interval: slowInt, NextPollAt: t0, CreatedAt: t0},
		} {
			insert(t, s, w)
		}
		var slowPolls []time.Duration
		for tick := t0; !tick.After(t0.Add(18 * time.Hour)); tick = tick.Add(fastInt) {
			due, err := s.ClaimDuePolls(ctx, tick)
			if err != nil {
				t.Fatal(err)
			}
			for _, w := range due {
				if w.ID == "slow" {
					slowPolls = append(slowPolls, tick.Sub(t0))
				}
			}
		}
		wantSlow := []time.Duration{0, 6 * time.Hour, 12 * time.Hour, 18 * time.Hour}
		if len(slowPolls) != len(wantSlow) {
			t.Fatalf("slow poll times = %v, want %v", slowPolls, wantSlow)
		}
		for i := range wantSlow {
			if slowPolls[i] != wantSlow[i] {
				t.Fatalf("slow poll[%d] = %s, want %s (all: %v)", i, slowPolls[i], wantSlow[i], slowPolls)
			}
		}
	})

	t.Run("claimOverdueDistinctNextPoll", func(t *testing.T) {
		// Differently-scheduled overdue watches of the same interval must not
		// stretch each other on ClaimDuePolls (only identical (next_poll_at, interval)
		// cohorts stagger).
		s := open(t, tempDB(t))
		insert(t, s, Watch{ID: "ov-a", Subject: "x:a", Spec: json.RawMessage(`{}`), Origin: OriginConfig, Interval: repoInt, NextPollAt: t0.Add(-20 * time.Second), CreatedAt: t0})
		insert(t, s, Watch{ID: "ov-b", Subject: "x:b", Spec: json.RawMessage(`{}`), Origin: OriginConfig, Interval: repoInt, NextPollAt: t0.Add(-5 * time.Second), CreatedAt: t0})
		if due, err := s.ClaimDuePolls(ctx, t0); err != nil || len(due) != 2 {
			t.Fatalf("overdue ClaimDuePolls = %d, err %v", len(due), err)
		}
		for _, id := range []string{"ov-a", "ov-b"} {
			w, _ := s.Watch(ctx, id)
			if got := w.NextPollAt.Sub(t0); got != repoInt {
				t.Fatalf("differently-scheduled overdue watch %s stretched: delta = %s, want %s", id, got, repoInt)
			}
		}
	})
}

func TestClaimDuePollsLargeIntervalNoOverflow(t *testing.T) {
	t.Parallel()
	s := open(t, tempDB(t))
	// > half of math.MaxInt64 nanoseconds (~200 years): interval + interval/2
	// overflows int64 if added as a single time.Duration.
	const huge = time.Duration(200 * 365 * 24 * time.Hour)
	for _, id := range []string{"huge-a", "huge-b"} {
		insert(t, s, Watch{ID: id, Subject: "x:" + id, Spec: json.RawMessage(`{}`), Origin: OriginConfig, Interval: huge, NextPollAt: t0, CreatedAt: t0})
	}
	if due, err := s.ClaimDuePolls(ctx, t0); err != nil || len(due) != 2 {
		t.Fatalf("ClaimDuePolls = %d, err %v", len(due), err)
	}
	wb, err := s.Watch(ctx, "huge-b")
	if err != nil {
		t.Fatal(err)
	}
	want := t0.Add(huge).Add(huge / 2)
	if !wb.NextPollAt.Equal(want) {
		t.Fatalf("huge-b NextPollAt = %v, want %v (overflowed?)", wb.NextPollAt, want)
	}
}

func TestUpgradeFromV5ToV6PreservesRowsAndAddsRefExpiryWebhook(t *testing.T) {
	t.Parallel()
	path := tempDB(t)
	raw, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	for i := range 5 {
		if _, err := raw.Exec(migrations[i]); err != nil {
			raw.Close()
			t.Fatalf("migration %d: %v", i+1, err)
		}
	}
	if _, err := raw.Exec(`PRAGMA user_version = 5`); err != nil {
		raw.Close()
		t.Fatal(err)
	}
	if _, err := raw.Exec(`
		INSERT INTO watches (id, subject, reset_key, spec, origin, status, interval_ms, next_poll_at, created_at)
		VALUES ('w_old', 'github.pr:acme/app#1', 'acme/app#1', '{"id":"w_old","kind":"github.pr","ref":"acme/app#1","target":"bot"}', 'api', 'active', 60000, ?, ?)`,
		ms(t0), ms(t0)); err != nil {
		raw.Close()
		t.Fatal(err)
	}
	if _, err := raw.Exec(`
		INSERT INTO events (stream, subject, watch_id, route, kind, summary, transition, created_at)
		VALUES (?, 'github.pr:acme/app#1', 'w_old', '', 'substantive', 'changed', '{"kind":"substantive","state":{"s":"a"}}', ?)`,
		WatchStream("w_old"), ms(t0)); err != nil {
		raw.Close()
		t.Fatal(err)
	}
	if _, err := raw.Exec(`
		INSERT INTO outbox (event_id, stream, target, args, status, attempts, next_attempt_at, created_at)
		VALUES (1, ?, 'bot', '{}', 'pending', 0, ?, ?)`,
		WatchStream("w_old"), ms(t0), ms(t0)); err != nil {
		raw.Close()
		t.Fatal(err)
	}
	raw.Close()

	s := open(t, path)
	var version int
	if err := s.db.QueryRow(`PRAGMA user_version`).Scan(&version); err != nil {
		t.Fatal(err)
	}
	if version != len(migrations) {
		t.Fatalf("user_version = %d, want %d", version, len(migrations))
	}
	for _, idx := range []string{"watches_ref", "watches_expires"} {
		var n int
		if err := s.db.QueryRow(`SELECT COUNT(*) FROM sqlite_master WHERE type = 'index' AND name = ?`, idx).Scan(&n); err != nil {
			t.Fatal(err)
		}
		if n != 1 {
			t.Fatalf("index %s missing after migration 6", idx)
		}
	}
	w, err := s.Watch(ctx, "w_old")
	if err != nil {
		t.Fatal(err)
	}
	if w.Ref != "" || !w.ExpiresAt.IsZero() || w.Status != Active {
		t.Fatalf("upgraded watch = %+v", w)
	}
	evs, err := s.Events(ctx, "github.pr:acme/app#1", 10)
	if err != nil || len(evs) != 1 || evs[0].WatchRef != "" {
		t.Fatalf("upgraded events = %+v (err %v)", evs, err)
	}
	rows, err := s.Outbox(ctx, Pending, 10)
	if err != nil || len(rows) != 1 || len(rows[0].Webhook) != 0 || rows[0].WatchRef != "" {
		t.Fatalf("upgraded outbox = %+v (err %v)", rows, err)
	}
}

// Wakes queued before events recorded their watch's origin get it from the
// watch. One whose watch is already gone stays unknown, which no allowlist
// check may take for a config watch.
func TestUpgradeFromV6RecordsTheOriginOfQueuedWakes(t *testing.T) {
	t.Parallel()
	path := tempDB(t)
	raw, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	seed := append(slices.Clone(migrations[:6]), `PRAGMA user_version = 6`,
		`INSERT INTO watches (id, subject, spec, origin, status, interval_ms, next_poll_at, created_at)
			VALUES ('w_api', 's', '{}', 'api', 'active', 60000, 1, 1), ('w_cfg', 's', '{}', 'config', 'active', 60000, 1, 1)`,
		`INSERT INTO events (stream, subject, watch_id, route, kind, summary, transition, created_at)
			SELECT value, 's', value, '', 'substantive', 'x', '{}', 1 FROM json_each('["w_api","w_cfg","w_gone",""]')`,
		`INSERT INTO outbox (event_id, stream, target, status, next_attempt_at, created_at)
			SELECT id, stream, '@webhook', 'pending', 1, 1 FROM events`)
	for _, q := range seed {
		if _, err := raw.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	rows, err := open(t, path).Outbox(ctx, Pending, 10)
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]string{}
	for _, r := range rows {
		got[r.WatchID] = r.WatchOrigin
	}
	if want := map[string]string{"w_api": OriginAPI, "w_cfg": OriginConfig, "w_gone": "", "": ""}; !maps.Equal(got, want) {
		t.Fatalf("origins after the upgrade = %v, want %v", got, want)
	}
}

func TestWatchExpiryRetiresAtomicallyAndStopsPolling(t *testing.T) {
	t.Parallel()
	s := open(t, tempDB(t))
	clock := t0
	s.SetNow(func() time.Time { return clock })
	expAt := t0.Add(5 * time.Minute)
	insert(t, s, Watch{
		ID: "w_exp", Subject: "http.json:https://example.com/a", Ref: "job-exp",
		Spec: json.RawMessage(`{}`), Origin: OriginAPI, Interval: time.Hour,
		ExpiresAt: expAt, NextPollAt: t0, CreatedAt: t0,
	})
	insert(t, s, Watch{
		ID: "w_done", Subject: "http.json:https://example.com/b", Ref: "job-done",
		Spec: json.RawMessage(`{}`), Origin: OriginAPI, Interval: time.Hour,
		ExpiresAt: expAt, NextPollAt: t0, CreatedAt: t0,
	})

	// Seed baseline snapshot for w_exp and complete w_done before expiry.
	uExp := Update{
		Stream: WatchStream("w_exp"), Subject: "http.json:https://example.com/a", WatchID: "w_exp", WatchRef: "job-exp", Targets: []string{"bot"},
		Eval: func(prev transition.Snapshot) (transition.Snapshot, *transition.Transition, error) {
			return transition.Snapshot{Fields: map[string]any{"status": "waiting"}, Fingerprint: "fp1"}, nil, nil
		},
	}
	uDone := Update{
		Stream: WatchStream("w_done"), Subject: "http.json:https://example.com/b", WatchID: "w_done", WatchRef: "job-done", Targets: []string{"bot"},
		Eval: func(prev transition.Snapshot) (transition.Snapshot, *transition.Transition, error) {
			return transition.Snapshot{Fields: map[string]any{"status": "done"}, Fingerprint: "fp2", Completed: true}, nil, nil
		},
	}
	if _, err := s.Apply(ctx, t0, Batch{Updates: []Update{uExp, uDone}}); err != nil {
		t.Fatal(err)
	}

	// NextExpiryAt reports expAt for the active watch.
	if nextExp, ok, err := s.NextExpiryAt(ctx); err != nil || !ok || !nextExp.Equal(expAt) {
		t.Fatalf("NextExpiryAt = %v, %v, %v; want %v", nextExp, ok, err, expAt)
	}

	// At expAt, ClaimDuePolls must NOT claim the expired watch even before ExpireWatches runs.
	clock = expAt
	if due, err := s.ClaimDuePolls(ctx, expAt); err != nil || len(due) != 0 {
		t.Fatalf("ClaimDuePolls at expAt = %+v (err %v), want 0", due, err)
	}
	// Fold must NOT nudge an expired watch.
	fold := observe("route:r:x", transition.Observation{"v": 1}, "bot")
	fold.Subject, fold.Fold = "http.json:https://example.com/a", true
	if res, err := s.Apply(ctx, expAt, Batch{Updates: []Update{fold}}); err != nil || res.Nudged != 0 {
		t.Fatalf("Fold at expAt nudged expired watch: %+v %v", res, err)
	}

	webhookSpec := json.RawMessage(`{"url":"https://cb.example.com/exp"}`)
	expired, err := s.ExpireWatches(ctx, func(w Watch) (ExpireResolution, error) {
		return ExpireResolution{Targets: []string{"bot", "@webhook"}, Args: map[string]string{"k": "v"}, WebhookTarget: "@webhook", Webhook: webhookSpec}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(expired) != 1 || expired[0].ID != "w_exp" || expired[0].Status != Expired {
		t.Fatalf("expired = %+v, want only w_exp", expired)
	}
	if got, _ := s.Watch(ctx, "w_exp"); got.Status != Expired {
		t.Fatalf("w_exp status = %s, want expired", got.Status)
	}
	if got, _ := s.Watch(ctx, "w_done"); got.Status != Completed {
		t.Fatalf("w_done status = %s, want completed", got.Status)
	}
	if _, ok, _ := s.NextExpiryAt(ctx); ok {
		t.Fatal("NextExpiryAt still reported an expiry after all watches retired")
	}

	// Verify atomic expired event and outbox rows (both named target and @webhook).
	// Note: the non-nudged fold route fell through and emitted an event on the
	// same subject, so the newest event (evs[0]) is w_exp's expired event.
	evs, err := s.Events(ctx, "http.json:https://example.com/a", 10)
	if err != nil || len(evs) < 1 || evs[0].WatchID != "w_exp" || evs[0].Kind != string(transition.Expired) || evs[0].WatchRef != "job-exp" {
		t.Fatalf("expired events = %+v (err %v)", evs, err)
	}
	var tr transition.Transition
	if err := transition.Decode(evs[0].Transition, &tr); err != nil || tr.State["status"] != "waiting" {
		t.Fatalf("expired transition = %+v (err %v), want last snapshot state preserved", tr, err)
	}
	rows, err := s.Outbox(ctx, Pending, 10)
	if err != nil {
		t.Fatal(err)
	}
	var expRows []OutboxRow
	for _, r := range rows {
		if r.EventID == evs[0].ID {
			expRows = append(expRows, r)
		}
	}
	if len(expRows) != 2 {
		t.Fatalf("outbox rows for expired event = %+v, want 2", expRows)
	}
	sawWebhook := false
	for _, r := range expRows {
		if r.WatchRef != "job-exp" {
			t.Fatalf("outbox row missing WatchRef: %+v", r)
		}
		if r.Target == "@webhook" {
			sawWebhook = string(r.Webhook) == string(webhookSpec)
		}
	}
	if !sawWebhook {
		t.Fatalf("inline webhook row missing webhook spec: %+v", expRows)
	}
}

func TestWatchesByRefAndIdempotentDeleteByRef(t *testing.T) {
	t.Parallel()
	s := open(t, tempDB(t))
	for _, w := range []Watch{
		{ID: "w1", Subject: "x:1", Ref: "corr-a", Spec: json.RawMessage(`{}`), Origin: OriginAPI, Interval: time.Minute, NextPollAt: t0, CreatedAt: t0},
		{ID: "w2", Subject: "x:2", Ref: "corr-a", Spec: json.RawMessage(`{}`), Origin: OriginAPI, Interval: time.Minute, NextPollAt: t0, CreatedAt: t0.Add(time.Second)},
		{ID: "w3", Subject: "x:3", Ref: "corr-a", Spec: json.RawMessage(`{}`), Origin: OriginAPI, Interval: time.Minute, NextPollAt: t0, CreatedAt: t0.Add(2 * time.Second)},
		{ID: "w4", Subject: "x:4", Ref: "corr-b", Spec: json.RawMessage(`{}`), Origin: OriginAPI, Interval: time.Minute, NextPollAt: t0, CreatedAt: t0},
	} {
		insert(t, s, w)
	}
	// Mark w3 completed so DeleteWatchesByRef leaves retired watches untouched.
	complete := Update{
		Stream: WatchStream("w3"), Subject: "x:3", WatchID: "w3",
		Eval: func(prev transition.Snapshot) (transition.Snapshot, *transition.Transition, error) {
			return transition.Snapshot{Fields: map[string]any{"done": true}, Fingerprint: "done", Completed: true}, nil, nil
		},
	}
	if _, err := s.Apply(ctx, t0, Batch{Updates: []Update{complete}}); err != nil {
		t.Fatal(err)
	}

	byRef, err := s.WatchesFiltered(ctx, "corr-a", "")
	if err != nil || len(byRef) != 3 {
		t.Fatalf("WatchesFiltered(corr-a) = %d, err %v; want 3", len(byRef), err)
	}

	ids, err := s.DeleteWatchesByRef(ctx, "corr-a")
	if err != nil || len(ids) != 2 || ids[0] != "w1" || ids[1] != "w2" {
		t.Fatalf("DeleteWatchesByRef(corr-a) = %v, err %v; want [w1 w2]", ids, err)
	}
	// Second cancel on the same ref (with completed w3 still present) is a clean idempotent no-op.
	ids2, err := s.DeleteWatchesByRef(ctx, "corr-a")
	if err != nil || len(ids2) != 0 {
		t.Fatalf("second DeleteWatchesByRef(corr-a) = %v, err %v; want []", ids2, err)
	}
	// Unknown ref is also a clean idempotent no-op.
	idsUnknown, err := s.DeleteWatchesByRef(ctx, "does-not-exist")
	if err != nil || len(idsUnknown) != 0 {
		t.Fatalf("DeleteWatchesByRef(unknown) = %v, err %v; want []", idsUnknown, err)
	}
	// Completed w3 and unrelated w4 remain untouched.
	if w3, err := s.Watch(ctx, "w3"); err != nil || w3.Status != Completed {
		t.Fatalf("w3 after ref cancel = %+v, err %v", w3, err)
	}
	if w4, err := s.Watch(ctx, "w4"); err != nil || w4.Status != Active {
		t.Fatalf("w4 after corr-a cancel = %+v, err %v", w4, err)
	}
}

func TestPartialIndexQueryPlans(t *testing.T) {
	t.Parallel()
	s := open(t, tempDB(t))
	s.SetNow(func() time.Time { return t0 })
	for i := range 50 {
		insert(t, s, Watch{
			ID:         fmt.Sprintf("w-%02d", i),
			Subject:    fmt.Sprintf("http.json:https://example.com/%d", i),
			Ref:        fmt.Sprintf("ref-%d", i%5),
			Spec:       json.RawMessage(`{}`),
			Origin:     OriginAPI,
			Interval:   time.Minute,
			ExpiresAt:  t0.Add(time.Duration(i+1) * time.Minute),
			NextPollAt: t0,
			CreatedAt:  t0,
		})
	}

	cases := []struct {
		name      string
		query     string
		args      []any
		wantIndex string
	}{
		{
			name:      "WatchesByRef",
			query:     watchesByRefQuery,
			args:      []any{"ref-1"},
			wantIndex: "watches_ref",
		},
		{
			name:      "DeleteWatchesByRef",
			query:     deleteWatchesByRefQuery,
			args:      []any{"ref-1"},
			wantIndex: "watches_ref",
		},
		{
			name:      "NextExpiryAt",
			query:     nextExpiryAtQuery,
			wantIndex: "watches_expires",
		},
		{
			name:      "ExpireWatches",
			query:     expireDueWatchesQuery,
			args:      []any{ms(t0.Add(10 * time.Minute))},
			wantIndex: "watches_expires",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rows, err := s.db.QueryContext(ctx, "EXPLAIN QUERY PLAN "+tc.query, tc.args...)
			if err != nil {
				t.Fatalf("EXPLAIN QUERY PLAN: %v", err)
			}
			defer rows.Close()
			var plan []string
			for rows.Next() {
				var id, parent, notused int
				var detail string
				if err := rows.Scan(&id, &parent, &notused, &detail); err != nil {
					t.Fatal(err)
				}
				plan = append(plan, detail)
			}
			joined := fmt.Sprint(plan)
			if !strings.Contains(joined, "USING INDEX "+tc.wantIndex) && !strings.Contains(joined, "USING COVERING INDEX "+tc.wantIndex) {
				t.Fatalf("plan %q does not use index %s", joined, tc.wantIndex)
			}
			if strings.Contains(joined, "SCAN watches") {
				t.Fatalf("plan %q fell back to full table SCAN watches", joined)
			}
		})
	}
}

func TestLateWritesAfterExpiryAreDropped(t *testing.T) {
	t.Parallel()
	s := open(t, tempDB(t))
	expAt := t0.Add(350 * time.Millisecond)
	lateAt := t0.Add(650 * time.Millisecond)
	clock := t0
	s.SetNow(func() time.Time { return clock })

	// 1. Late Apply (observed before expiry, committed at or after expiry) must not complete or update snapshot/bookkeeping.
	insert(t, s, Watch{
		ID: "w_late_apply", Subject: "http.json:https://example.com/1", Ref: "late-1",
		Spec: json.RawMessage(`{}`), Origin: OriginAPI, Interval: time.Minute,
		ExpiresAt: expAt, NextPollAt: t0, CreatedAt: t0,
	})
	clock = lateAt
	completePolicy := mustCompilePolicy(transition.PolicyConfig{EmitInitial: true, AutoComplete: transition.Match{"status": {In: []string{"done"}}}})
	got, err := s.Apply(ctx, t0.Add(100*time.Millisecond), Batch{
		Poll: "w_late_apply",
		Updates: []Update{{
			Stream: WatchStream("w_late_apply"), Subject: "http.json:https://example.com/1", WatchID: "w_late_apply", Targets: []string{"bot"},
			Eval: func(prev transition.Snapshot) (transition.Snapshot, *transition.Transition, error) {
				return transition.Evaluate(prev, transition.Observation{"status": "done"}, completePolicy, t0.Add(100*time.Millisecond))
			},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if got.Active || got.Transitions != 0 {
		t.Fatalf("late Apply committed after expiry: %+v", got)
	}
	if w, _ := s.Watch(ctx, "w_late_apply"); w.Status != Active || !w.LastPollAt.IsZero() {
		t.Fatalf("late Apply mutated watch: %+v", w)
	}
	if evs, _ := s.Events(ctx, "http.json:https://example.com/1", 10); len(evs) != 0 {
		t.Fatalf("late Apply wrote %d events, want 0", len(evs))
	}

	// 2. Late RecordPollFailure and RecordPoll at or after expiry are no-ops.
	emitted, err := s.RecordPollFailure(ctx, PollFailure{
		WatchID: "w_late_apply", Subject: "http.json:https://example.com/1",
		Started: t0.Add(100 * time.Millisecond), ErrMsg: "404", Permanent: true, Targets: []string{"bot"},
	})
	if err != nil || emitted {
		t.Fatalf("late RecordPollFailure: emitted=%v err=%v", emitted, err)
	}
	if err := s.RecordPoll(ctx, "w_late_apply", t0.Add(100*time.Millisecond), lateAt.Add(time.Hour), "429"); err != nil {
		t.Fatal(err)
	}
	if w, _ := s.Watch(ctx, "w_late_apply"); w.ConsecutiveFailures != 0 || w.LastError != "" || !w.LastPollAt.IsZero() {
		t.Fatalf("late error/rate-limit mutated watch: %+v", w)
	}

	// 3. InsertWatchWithBaseline whose commit time >= expires_at inserts directly as expired with one expired event and zero baseline/completion.
	wInit := Watch{
		ID: "w_late_init", Subject: "http.json:https://example.com/2", Ref: "late-2",
		Spec: json.RawMessage(`{}`), Origin: OriginAPI, Interval: time.Minute,
		ExpiresAt: expAt, LastPollAt: t0,
	}
	ok, applied, err := s.InsertWatchWithBaseline(ctx, wInit, t0, &Update{
		Stream: WatchStream("w_late_init"), Subject: wInit.Subject, WatchID: "w_late_init", WatchRef: "late-2", Targets: []string{"bot"},
		Eval: func(prev transition.Snapshot) (transition.Snapshot, *transition.Transition, error) {
			t.Fatal("initial Eval must not run when watch already expired at commit time")
			return prev, nil, nil
		},
	})
	if err != nil || !ok || applied.Active || applied.Transitions != 1 {
		t.Fatalf("late InsertWatchWithBaseline: ok=%v applied=%+v err=%v", ok, applied, err)
	}
	if w, _ := s.Watch(ctx, "w_late_init"); w.Status != Expired || !w.LastPollAt.IsZero() {
		t.Fatalf("late init watch = %+v, want expired with zero LastPollAt", w)
	}
	evs, _ := s.Events(ctx, wInit.Subject, 10)
	if len(evs) != 1 || evs[0].Kind != string(transition.Expired) || evs[0].WatchRef != "late-2" {
		t.Fatalf("late init events = %+v, want 1 expired event", evs)
	}
}

func TestSQLiteWriteLockContentionAcrossDeadline(t *testing.T) {
	t.Parallel()
	path := tempDB(t)
	s := open(t, path)

	var ahead atomic.Int64
	s.SetNow(func() time.Time { return time.Now().Add(time.Duration(ahead.Load())) })
	// passDeadline moves the clock two hours ahead once a write waits for SQLite's
	// lock, or has returned without waiting.
	passDeadline := func(returned func() bool) {
		for len(s.writeSem) == 0 && !returned() {
			time.Sleep(time.Millisecond)
		}
		time.Sleep(60 * time.Millisecond) // From the store's own lock into BEGIN IMMEDIATE.
		ahead.Add(int64(2 * time.Hour))
	}

	blockerDB, err := sql.Open("sqlite", sqliteDSN(path))
	if err != nil {
		t.Fatal(err)
	}
	defer blockerDB.Close()

	holdImmediate := func(t *testing.T) func() {
		t.Helper()
		tx, err := blockerDB.BeginTx(ctx, nil)
		if err != nil {
			t.Fatalf("blocker BeginTx: %v", err)
		}
		return func() {
			if err := tx.Rollback(); err != nil {
				t.Errorf("blocker rollback: %v", err)
			}
		}
	}

	completePolicy := mustCompilePolicy(transition.PolicyConfig{
		EmitInitial:  true,
		AutoComplete: transition.Match{"status": {In: []string{"done"}}},
	})

	// 1. Scheduled poll started BEFORE expires_at blocks on BEGIN IMMEDIATE across
	// expires_at; once released, s.now() sampled AFTER BeginTx is past expires_at,
	// so the late completion is dropped and ExpireWatches emits one expired event.
	pollExp := s.now().Add(time.Hour)
	insert(t, s, Watch{
		ID: "w_lock_poll", Subject: "http.json:https://example.com/lock-poll", Ref: "lock-poll",
		Spec: json.RawMessage(`{}`), Origin: OriginAPI, Interval: time.Minute,
		ExpiresAt: pollExp, NextPollAt: s.now(), CreatedAt: s.now(),
	})

	release := holdImmediate(t)
	type applyRes struct {
		got Applied
		err error
	}
	applyCh := make(chan applyRes, 1)
	startedBefore := s.now()
	go func() {
		got, err := s.Apply(ctx, startedBefore, Batch{
			Poll: "w_lock_poll",
			Updates: []Update{{
				Stream: WatchStream("w_lock_poll"), Subject: "http.json:https://example.com/lock-poll", WatchID: "w_lock_poll", WatchRef: "lock-poll", Targets: []string{"bot"},
				Eval: func(prev transition.Snapshot) (transition.Snapshot, *transition.Transition, error) {
					return transition.Evaluate(prev, transition.Observation{"status": "done"}, completePolicy, startedBefore)
				},
			}},
		})
		applyCh <- applyRes{got, err}
	}()
	passDeadline(func() bool { return len(applyCh) > 0 })
	release()

	ar := <-applyCh
	if ar.err != nil {
		t.Fatalf("blocked Apply: %v", ar.err)
	}
	if ar.got.Active || ar.got.Transitions != 0 {
		t.Fatalf("blocked Apply completed after lock crossed expires_at: %+v", ar.got)
	}
	expired, err := s.ExpireWatches(ctx, func(w Watch) (ExpireResolution, error) {
		return ExpireResolution{Targets: []string{"bot"}}, nil
	})
	if err != nil || len(expired) != 1 || expired[0].ID != "w_lock_poll" {
		t.Fatalf("ExpireWatches after blocked Apply = %+v (err %v)", expired, err)
	}
	evs, _ := s.Events(ctx, "http.json:https://example.com/lock-poll", 10)
	if len(evs) != 1 || evs[0].Kind != string(transition.Expired) {
		t.Fatalf("lock-poll events = %+v, want exactly 1 expired event", evs)
	}

	// 2. Initial registration with absolute expires_at started BEFORE expires_at
	// blocks on BEGIN IMMEDIATE across expires_at; once released, it inserts
	// directly as expired with one expired event and zero late completion.
	initExp := s.now().Add(time.Hour)
	release2 := holdImmediate(t)
	type initRes struct {
		ok  bool
		got Applied
		err error
	}
	initCh := make(chan initRes, 1)
	initStarted := s.now()
	go func() {
		w := Watch{
			ID: "w_lock_init", Subject: "http.json:https://example.com/lock-init", Ref: "lock-init",
			Spec: json.RawMessage(`{}`), Origin: OriginAPI, Interval: time.Minute,
			ExpiresAt: initExp, LastPollAt: initStarted,
		}
		ok, got, err := s.InsertWatchWithBaseline(ctx, w, initStarted, &Update{
			Stream: WatchStream("w_lock_init"), Subject: w.Subject, WatchID: "w_lock_init", WatchRef: "lock-init", Targets: []string{"bot"},
			Eval: func(prev transition.Snapshot) (transition.Snapshot, *transition.Transition, error) {
				return transition.Evaluate(prev, transition.Observation{"status": "done"}, completePolicy, initStarted)
			},
		})
		initCh <- initRes{ok, got, err}
	}()
	passDeadline(func() bool { return len(initCh) > 0 })
	release2()

	ir := <-initCh
	if ir.err != nil || !ir.ok || ir.got.Active || ir.got.Transitions != 1 {
		t.Fatalf("blocked InsertWatchWithBaseline = ok:%v got:%+v err:%v", ir.ok, ir.got, ir.err)
	}
	if w, _ := s.Watch(ctx, "w_lock_init"); w.Status != Expired || !w.LastPollAt.IsZero() {
		t.Fatalf("lock-init watch = %+v, want expired with zero LastPollAt", w)
	}
	evs2, _ := s.Events(ctx, "http.json:https://example.com/lock-init", 10)
	if len(evs2) != 1 || evs2[0].Kind != string(transition.Expired) {
		t.Fatalf("lock-init events = %+v, want exactly 1 expired event", evs2)
	}
}

func TestReconcileConfigTTLUpdates(t *testing.T) {
	t.Parallel()
	s := open(t, tempDB(t))
	mk := func(ttl time.Duration, abs time.Time) Watch {
		return Watch{
			ID: "cfg-w", Subject: "http.json:https://example.com/cfg", ResetKey: "https://example.com/cfg",
			Spec: json.RawMessage(`{}`), Interval: time.Minute, TTL: ttl, ExpiresAt: abs,
		}
	}

	// Initial insert with relative ttl=1h -> expires at t0+1h.
	if err := s.Reconcile(ctx, nil, []Watch{mk(time.Hour, t0.Add(time.Hour))}, t0); err != nil {
		t.Fatal(err)
	}
	w, _ := s.Watch(ctx, "cfg-w")
	if !w.ExpiresAt.Equal(t0.Add(time.Hour)) {
		t.Fatalf("initial expires_at = %v, want %v", w.ExpiresAt, t0.Add(time.Hour))
	}

	// Unchanged TTL on restart at t0+10m preserves exact deadline t0+1h (created_at + 1h).
	t1 := t0.Add(10 * time.Minute)
	if err := s.Reconcile(ctx, nil, []Watch{mk(time.Hour, t1.Add(time.Hour))}, t1); err != nil {
		t.Fatal(err)
	}
	w, _ = s.Watch(ctx, "cfg-w")
	if !w.ExpiresAt.Equal(t0.Add(time.Hour)) {
		t.Fatalf("unchanged TTL drifted: got %v, want %v", w.ExpiresAt, t0.Add(time.Hour))
	}

	// Shortened TTL (1h -> 5s) updates deadline immediately to created_at + 5s (<= t1, ready to expire).
	if err := s.Reconcile(ctx, nil, []Watch{mk(5*time.Second, t1.Add(5*time.Second))}, t1); err != nil {
		t.Fatal(err)
	}
	w, _ = s.Watch(ctx, "cfg-w")
	if !w.ExpiresAt.Equal(t0.Add(5 * time.Second)) {
		t.Fatalf("shortened TTL: got %v, want %v", w.ExpiresAt, t0.Add(5*time.Second))
	}

	// Lengthened TTL (5s -> 2h) extends deadline to created_at + 2h.
	if err := s.Reconcile(ctx, nil, []Watch{mk(2*time.Hour, t1.Add(2*time.Hour))}, t1); err != nil {
		t.Fatal(err)
	}
	w, _ = s.Watch(ctx, "cfg-w")
	if !w.ExpiresAt.Equal(t0.Add(2 * time.Hour)) {
		t.Fatalf("lengthened TTL: got %v, want %v", w.ExpiresAt, t0.Add(2*time.Hour))
	}

	// Relative-to-absolute switches to configured absolute expires_at.
	absDeadline := t0.Add(6 * time.Hour)
	if err := s.Reconcile(ctx, nil, []Watch{mk(0, absDeadline)}, t1); err != nil {
		t.Fatal(err)
	}
	w, _ = s.Watch(ctx, "cfg-w")
	if !w.ExpiresAt.Equal(absDeadline) {
		t.Fatalf("relative-to-absolute: got %v, want %v", w.ExpiresAt, absDeadline)
	}

	// Absolute-to-relative switches back to created_at + ttl.
	if err := s.Reconcile(ctx, nil, []Watch{mk(30*time.Minute, t1.Add(30*time.Minute))}, t1); err != nil {
		t.Fatal(err)
	}
	w, _ = s.Watch(ctx, "cfg-w")
	if !w.ExpiresAt.Equal(t0.Add(30 * time.Minute)) {
		t.Fatalf("absolute-to-relative: got %v, want %v", w.ExpiresAt, t0.Add(30*time.Minute))
	}

	// Clearing TTL clears expires_at to zero.
	if err := s.Reconcile(ctx, nil, []Watch{mk(0, time.Time{})}, t1); err != nil {
		t.Fatal(err)
	}
	w, _ = s.Watch(ctx, "cfg-w")
	if !w.ExpiresAt.IsZero() {
		t.Fatalf("cleared TTL: got %v, want zero", w.ExpiresAt)
	}
}

func TestPruneHistoryCleansRetiredWatchesAndStaleSnapshots(t *testing.T) {
	t.Parallel()
	s := open(t, tempDB(t))
	clock := t0
	s.SetNow(func() time.Time { return clock })

	cutoff := t0.Add(30 * 24 * time.Hour)
	oldTime := cutoff.Add(-2 * time.Hour)
	newTime := cutoff.Add(2 * time.Hour)

	completePolicy := mustCompilePolicy(transition.PolicyConfig{
		EmitInitial:  true,
		AutoComplete: transition.Match{"state": {In: []string{"done"}}},
	})
	routePolicy := mustCompilePolicy(transition.PolicyConfig{EmitInitial: true})

	// Reconcile two routes: "alerts" and "oneshot", plus one config watch that will complete.
	cfgWatch := Watch{
		ID: "cfg-done", Subject: "http.json:http://cfg", ResetKey: "http://cfg",
		Spec: json.RawMessage(`{}`), Interval: time.Minute,
	}
	if err := s.Reconcile(ctx, []Route{{Name: "alerts"}, {Name: "oneshot"}}, []Watch{cfgWatch}, oldTime); err != nil {
		t.Fatal(err)
	}

	// API watches:
	// 1. api-old-completed: completed before cutoff, outbox delivered -> pruned (watch + snapshot).
	// 2. api-old-pending: completed before cutoff, outbox still pending -> KEPT (watch + snapshot).
	// 3. api-old-expired: expired before cutoff, outbox delivered -> pruned (watch + snapshot).
	// 4. api-new-completed: completed after cutoff -> KEPT.
	// 5. api-active: still active since before cutoff -> NEVER pruned.
	for _, w := range []Watch{
		{ID: "api-old-completed", Subject: "x:1", Spec: json.RawMessage(`{}`), Origin: OriginAPI, Interval: time.Minute, NextPollAt: oldTime, CreatedAt: oldTime},
		{ID: "api-old-pending", Subject: "x:2", Spec: json.RawMessage(`{}`), Origin: OriginAPI, Interval: time.Minute, NextPollAt: oldTime, CreatedAt: oldTime},
		{ID: "api-old-expired", Subject: "x:3", Spec: json.RawMessage(`{}`), Origin: OriginAPI, Interval: time.Minute, ExpiresAt: oldTime.Add(time.Minute), NextPollAt: oldTime, CreatedAt: oldTime},
		{ID: "api-new-completed", Subject: "x:4", Spec: json.RawMessage(`{}`), Origin: OriginAPI, Interval: time.Minute, NextPollAt: newTime, CreatedAt: oldTime},
		{ID: "api-active", Subject: "x:5", Spec: json.RawMessage(`{}`), Origin: OriginAPI, Interval: time.Minute, NextPollAt: oldTime, CreatedAt: oldTime},
	} {
		insert(t, s, w)
	}

	applyObs := func(at time.Time, id, subj, state, target string) {
		t.Helper()
		clock = at
		_, err := s.Apply(ctx, at, Batch{
			Poll: id,
			Updates: []Update{{
				Stream: WatchStream(id), Subject: subj, WatchID: id, Targets: []string{target},
				Eval: func(prev transition.Snapshot) (transition.Snapshot, *transition.Transition, error) {
					return transition.Evaluate(prev, transition.Observation{"state": state}, completePolicy, at)
				},
			}},
		})
		if err != nil {
			t.Fatalf("apply %s: %v", id, err)
		}
	}

	applyObs(oldTime, "cfg-done", "http.json:http://cfg", "done", "bot")
	applyObs(oldTime, "api-old-completed", "x:1", "done", "bot")
	applyObs(oldTime, "api-old-pending", "x:2", "done", "stuck")
	applyObs(oldTime, "api-old-expired", "x:3", "open", "bot")
	applyObs(oldTime, "api-active", "x:5", "open", "bot")
	applyObs(newTime, "api-new-completed", "x:4", "done", "bot")

	// Expire api-old-expired before cutoff.
	clock = oldTime.Add(2 * time.Minute)
	if exp, err := s.ExpireWatches(ctx, func(w Watch) (ExpireResolution, error) {
		return ExpireResolution{Targets: []string{"bot"}}, nil
	}); err != nil || len(exp) != 1 {
		t.Fatalf("ExpireWatches = %+v, err %v", exp, err)
	}

	// Webhook route snapshots:
	// 1. oneshot:item-1 seen before cutoff, never seen again -> snapshot pruned.
	// 2. alerts:disk seen before cutoff (firing), then reminded with IDENTICAL state after cutoff -> snapshot KEPT!
	sendRoute := func(at time.Time, route, subj, status string) {
		t.Helper()
		clock = at
		_, err := s.Apply(ctx, at, Batch{
			Route: route,
			Updates: []Update{{
				Stream: RouteStream(route, subj), Subject: subj, Route: route, Targets: []string{"bot"},
				Eval: func(prev transition.Snapshot) (transition.Snapshot, *transition.Transition, error) {
					return transition.Evaluate(prev, transition.Observation{"status": status}, routePolicy, at)
				},
			}},
		})
		if err != nil {
			t.Fatalf("route %s/%s: %v", route, subj, err)
		}
	}
	sendRoute(oldTime, "oneshot", "item-1", "created")
	sendRoute(oldTime, "alerts", "disk:/var", "firing")

	// Deliver all "bot" outbox rows (leaving api-old-pending on "stuck" pending).
	for {
		c, err := s.Claim(ctx, "bot", newTime.Add(time.Minute), false)
		if err != nil {
			t.Fatal(err)
		}
		if c == nil {
			break
		}
		deliveredAt := oldTime.Add(4 * time.Minute)
		if c.Stream == WatchStream("api-new-completed") {
			deliveredAt = newTime.Add(time.Minute)
		}
		if err := s.Delivered(ctx, c, deliveredAt); err != nil {
			t.Fatal(err)
		}
	}
	// Reminder for alerts:disk:/var with IDENTICAL state after cutoff refreshes updated_at.
	sendRoute(newTime, "alerts", "disk:/var", "firing")

	st, err := s.PruneHistory(ctx, cutoff)
	if err != nil {
		t.Fatalf("PruneHistory: %v", err)
	}
	if st.Watches != 2 || st.Snapshots != 4 {
		t.Fatalf("PruneHistory = %+v, want 2 watches and 4 snapshots (2 retired API + 1 retired config + 1 idle route)", st)
	}

	hasWatch := func(id string) bool {
		_, err := s.Watch(ctx, id)
		return err == nil
	}
	hasSnap := func(stream string) bool {
		var n int
		if err := s.db.QueryRow(`SELECT COUNT(*) FROM snapshots WHERE stream = ?`, stream).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n > 0
	}

	// Retired API watches past cutoff with no pending outbox must be pruned (watch + snapshot).
	for _, id := range []string{"api-old-completed", "api-old-expired"} {
		if hasWatch(id) {
			t.Errorf("retired API watch %s was not pruned", id)
		}
		if hasSnap(WatchStream(id)) {
			t.Errorf("snapshot for pruned watch %s still exists", id)
		}
	}
	// Retired API watch with pending outbox, recently retired API watch, and active API watch stay.
	for _, id := range []string{"api-old-pending", "api-new-completed", "api-active"} {
		if !hasWatch(id) {
			t.Errorf("watch %s should have been preserved", id)
		}
		if !hasSnap(WatchStream(id)) {
			t.Errorf("snapshot for %s should have been preserved", id)
		}
	}
	// Retired config watch row MUST stay (so Reconcile never resurrects it), while its dead snapshot is pruned.
	if !hasWatch("cfg-done") {
		t.Errorf("retired config watch cfg-done was deleted (would resurrect on restart)")
	}
	if hasSnap(WatchStream("cfg-done")) {
		t.Errorf("dead snapshot for retired config watch cfg-done was not pruned")
	}
	// Idle one-shot route snapshot must be pruned; reminded alert route snapshot must stay.
	if hasSnap(RouteStream("oneshot", "item-1")) {
		t.Errorf("idle route snapshot oneshot:item-1 was not pruned")
	}
	if !hasSnap(RouteStream("alerts", "disk:/var")) {
		t.Errorf("actively reminded route snapshot alerts:disk:/var was pruned")
	}
}

func TestReconcileRemovesDroppedRouteSnapshots(t *testing.T) {
	t.Parallel()
	s := open(t, tempDB(t))
	routePolicy := mustCompilePolicy(transition.PolicyConfig{EmitInitial: true})
	if err := s.Reconcile(ctx, []Route{{Name: "keep"}, {Name: "drop"}}, nil, t0); err != nil {
		t.Fatal(err)
	}
	for _, rt := range []string{"keep", "drop"} {
		_, err := s.Apply(ctx, t0, Batch{
			Route: rt, DeliveryID: "d-" + rt,
			Updates: []Update{{
				Stream: RouteStream(rt, "subj"), Subject: "subj", Route: rt, Targets: []string{"bot"},
				Eval: func(prev transition.Snapshot) (transition.Snapshot, *transition.Transition, error) {
					return transition.Evaluate(prev, transition.Observation{"v": 1}, routePolicy, t0)
				},
			}},
		})
		if err != nil {
			t.Fatal(err)
		}
	}

	if err := s.Reconcile(ctx, []Route{{Name: "keep"}}, nil, t0.Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	var dropSnaps, keepSnaps, dropSeen int
	s.db.QueryRow(`SELECT COUNT(*) FROM snapshots WHERE stream = ?`, RouteStream("drop", "subj")).Scan(&dropSnaps)
	s.db.QueryRow(`SELECT COUNT(*) FROM snapshots WHERE stream = ?`, RouteStream("keep", "subj")).Scan(&keepSnaps)
	s.db.QueryRow(`SELECT COUNT(*) FROM seen_deliveries WHERE route = 'drop'`).Scan(&dropSeen)
	if dropSnaps != 0 || dropSeen != 0 || keepSnaps != 1 {
		t.Fatalf("after removing route 'drop': dropSnaps=%d dropSeen=%d keepSnaps=%d, want 0, 0, 1", dropSnaps, dropSeen, keepSnaps)
	}
}

// A poll can complete a watch between the moment its recipient is found gone
// and the deletion. A retired watch and one of the config stay.
func TestDeleteActiveAPIWatch(t *testing.T) {
	t.Parallel()
	s := open(t, tempDB(t))
	s.SetNow(func() time.Time { return t0 })
	insert := func(id, origin string) {
		t.Helper()
		w := Watch{ID: id, Subject: id, Spec: json.RawMessage(`{}`), Origin: origin, Interval: time.Minute}
		if _, _, err := s.InsertWatchWithBaseline(ctx, w, t0, nil); err != nil {
			t.Fatal(err)
		}
	}
	for _, id := range []string{"active", "completed", "expired"} {
		insert(id, OriginAPI)
	}
	insert("config", OriginConfig)
	complete := Update{Stream: WatchStream("completed"), Subject: "completed", WatchID: "completed",
		Eval: func(transition.Snapshot) (transition.Snapshot, *transition.Transition, error) {
			return transition.Snapshot{Completed: true}, nil, nil
		}}
	if _, err := s.Apply(ctx, t0, Batch{Poll: "completed", Updates: []Update{complete}}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.db.Exec(`UPDATE watches SET status = ? WHERE id = 'expired'`, Expired); err != nil {
		t.Fatal(err)
	}
	for id, status := range map[string]string{"completed": Completed, "expired": Expired, "config": Active} {
		if err := s.DeleteActiveAPIWatch(ctx, id); !errors.Is(err, ErrNotFound) {
			t.Errorf("delete %s: err = %v, want ErrNotFound", id, err)
		}
		if w, err := s.Watch(ctx, id); err != nil || w.Status != status {
			t.Errorf("%s watch afterwards = %+v, %v", id, w, err)
		}
	}
	if err := s.DeleteActiveAPIWatch(ctx, "active"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Watch(ctx, "active"); !errors.Is(err, ErrNotFound) {
		t.Errorf("the active watch is still there: %v", err)
	}
}
