package store

import (
	"context"
	"database/sql"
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
	if err := s.Reconcile(ctx, []string{"alerts"}, nil, t0); err != nil {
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

func insert(t *testing.T, s *Store, w Watch) {
	t.Helper()
	if ok, err := s.InsertWatch(ctx, w); err != nil || !ok {
		t.Fatalf("insert %s: ok=%v err=%v", w.ID, ok, err)
	}
}

func TestInsertWatchNeverRepurposesAnID(t *testing.T) {
	s := open(t, tempDB(t))
	insert(t, s, Watch{ID: "w1", Subject: "github.pr:a/b#1", Spec: json.RawMessage(`{}`), Origin: OriginAPI, Interval: time.Minute, NextPollAt: t0, CreatedAt: t0})
	ok, err := s.InsertWatch(ctx, Watch{ID: "w1", Subject: "github.pr:evil/x#9", Spec: json.RawMessage(`{}`), Origin: OriginAPI, Interval: time.Minute, NextPollAt: t0, CreatedAt: t0})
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
	s := open(t, tempDB(t))
	if err := s.Reconcile(ctx, []string{"old"}, []Watch{configWatch("keep", "x:1")}, t0); err != nil {
		t.Fatal(err)
	}
	insert(t, s, Watch{ID: "api1", Subject: "x:2", Spec: json.RawMessage(`{}`), Origin: OriginAPI, Interval: time.Minute, NextPollAt: t0, CreatedAt: t0})

	err := s.Reconcile(ctx, []string{"new"}, []Watch{configWatch("fresh", "x:3"), configWatch("api1", "x:4")}, t0)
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
	s := open(t, tempDB(t))
	insert(t, s, Watch{ID: "w1", Subject: "x", Spec: json.RawMessage(`{}`), Origin: OriginAPI, Interval: time.Hour, NextPollAt: t0, CreatedAt: t0})
	if due, _ := s.ClaimDuePolls(ctx, t0); len(due) != 1 {
		t.Fatal("not due")
	}
	nudge := Update{Subject: "x", Fold: true}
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
	path := tempDB(t)
	raw, err := sql.Open("sqlite", path)
	if err != nil {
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

	var version int
	if err := s.db.QueryRow(`PRAGMA user_version`).Scan(&version); err != nil {
		t.Fatal(err)
	}
	if version != len(migrations) {
		t.Fatalf("user_version = %d, want %d", version, len(migrations))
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
			t.Fatalf("column %s still exists after migration 2", dropped)
		}
	}

	// Verify outbox_lease index is gone and new indexes exist.
	var leaseIdx int
	if err := s.db.QueryRow(`SELECT COUNT(*) FROM sqlite_master WHERE type = 'index' AND name = 'outbox_lease'`).Scan(&leaseIdx); err != nil {
		t.Fatal(err)
	}
	if leaseIdx != 0 {
		t.Fatal("outbox_lease index still exists after migration 2")
	}
	for _, idx := range []string{"outbox_due", "outbox_group"} {
		var n int
		if err := s.db.QueryRow(`SELECT COUNT(*) FROM sqlite_master WHERE type = 'index' AND name = ?`, idx).Scan(&n); err != nil {
			t.Fatal(err)
		}
		if n != 1 {
			t.Fatalf("index %s missing after migration 2", idx)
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
	s := open(t, tempDB(t))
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
		WatchID: "perm", Subject: "github.pr:a/b#1", Started: t0, Now: t0, ErrMsg: "GET x: 404 Not Found",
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
	emitted, err = s.RecordPollFailure(ctx, PollFailure{
		WatchID: "perm", Subject: "github.pr:a/b#1", Started: t1, Now: t1, ErrMsg: "GET x: 404 Not Found",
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
	if _, err := s.Apply(ctx, t2, Batch{Poll: "perm"}); err != nil {
		t.Fatal(err)
	}
	w, _ = s.Watch(ctx, "perm")
	if w.ConsecutiveFailures != 0 || w.ErrorWoken || w.LastError != "" {
		t.Fatalf("after recovery: %+v", w)
	}
	// A future distinct outage emits one error wake again.
	t3 := t2.Add(time.Minute)
	emitted, err = s.RecordPollFailure(ctx, PollFailure{
		WatchID: "perm", Subject: "github.pr:a/b#1", Started: t3, Now: t3, ErrMsg: "GET x: 410 Gone",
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
		emitted, err := s.RecordPollFailure(ctx, PollFailure{
			WatchID: "trans", Subject: "http.json:http://x", Started: at, Now: at, ErrMsg: "GET http://x: 500 error",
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
