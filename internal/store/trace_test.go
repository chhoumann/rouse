package store

import (
	"database/sql"
	"encoding/json"
	"slices"
	"testing"
	"time"

	"github.com/chhoumann/rouse/internal/trace"
	"github.com/chhoumann/rouse/internal/transition"
)

// Rows from before rouse kept traces stay as they were, deliver, and read as
// having no trace.
func TestUpgradeFromV8KeepsRowsWithoutATrace(t *testing.T) {
	t.Parallel()
	path := tempDB(t)
	raw, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	seed := append(slices.Clone(migrations[:8]), `PRAGMA user_version = 8`,
		`INSERT INTO watches (id, subject, spec, origin, status, interval_ms, next_poll_at, created_at)
			VALUES ('w', 's', '{}', 'api', 'active', 60000, 1, 1)`,
		`INSERT INTO events (id, stream, subject, watch_id, route, kind, summary, transition, created_at, watch_ref, watch_origin)
			SELECT value, '["watch","w"]', 's', 'w', '', 'substantive', 'sum ' || value, '{"kind":"substantive"}', value, 'ref', 'api'
			FROM json_each('[1,2,3,4]')`,
		`INSERT INTO outbox (event_id, stream, target, args, status, attempts, next_attempt_at, last_error, created_at, delivered_at)
			VALUES (1, '["watch","w"]', 'bot', '{"to":"me"}', 'delivered', 1, 1, '', 1, 2),
			       (2, '["watch","w"]', 'bot', '{"to":"me"}', 'dead', 300, 2, 'boom', 2, 0),
			       (3, '["watch","w"]', 'bot', '{"to":"me"}', 'delivering', 2, 3, 'slow', 3, 0),
			       (4, '["watch","w"]', 'bot', '{"to":"me"}', 'pending', 0, 4, '', 4, 0)`,
		`INSERT INTO folds (route, subject, observation, folded_at) VALUES ('hook', 's', '{"v":1}', 5)`,
		`INSERT INTO fold_watches (fold_id, watch_id) VALUES (1, 'w')`)
	for _, q := range seed {
		if _, err := raw.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	raw.Close()

	s := open(t, path)
	s.Unfold = unfoldBot
	var version int
	if err := s.db.QueryRow(`PRAGMA user_version`).Scan(&version); err != nil || version != len(migrations) || version < 9 {
		t.Fatalf("user_version = %d (err %v), want %d", version, err, len(migrations))
	}
	rows, _, err := s.OutboxPage(ctx, "", Page{Limit: 10})
	if err != nil || len(rows) != 4 {
		t.Fatalf("outbox = %+v (err %v), want the 4 rows", rows, err)
	}
	slices.Reverse(rows)
	want := []OutboxRow{
		{Status: Delivered, Attempts: 1, DeliveredAt: fromMS(2)},
		{Status: Dead, Attempts: 300, LastError: "boom"},
		{Status: Delivering, Attempts: 2, LastError: "slow"},
		{Status: Pending},
	}
	for i, r := range rows {
		w := want[i]
		if r.ID != int64(i+1) || r.Status != w.Status || r.Attempts != w.Attempts || r.LastError != w.LastError || !r.DeliveredAt.Equal(w.DeliveredAt) ||
			r.WatchRef != "ref" || r.Args["to"] != "me" || r.CreatedAt.UnixMilli() != int64(i+1) || r.Trace != (trace.Context{}) {
			t.Errorf("row %d after the upgrade = %+v", i+1, r)
		}
	}

	if id, tc, err := s.FoldTrace(ctx, "w"); err != nil || id != 0 || tc != (trace.Context{}) {
		t.Fatalf("FoldTrace = %d, %+v, %v; want none", id, tc, err)
	}
	// Releasing the old fold gives its wake a trace of its own.
	if err := s.DeleteWatch(ctx, "w"); err != nil {
		t.Fatal(err)
	}
	if err := s.ResetOrphanedDeliveries(ctx, t0); err != nil {
		t.Fatal(err)
	}
	rows, _, err = s.OutboxPage(ctx, "", Page{Limit: 1})
	if err != nil || len(rows) != 1 || rows[0].Route != "hook" || !rows[0].Trace.Valid() || rows[0].Trace.SpanID != "" {
		t.Fatalf("released fold = %+v (err %v), want a new trace without a parent", rows, err)
	}
	for _, want := range []int64{3, 4} {
		c, err := s.Claim(ctx, "bot", t0, false)
		if err != nil || c == nil || c.Rows[0].ID != want {
			t.Fatalf("claim = %+v (err %v), want row %d", c, err, want)
		}
		if err := s.Delivered(ctx, c, t0); err != nil {
			t.Fatal(err)
		}
	}
}

// Every kind of event keeps the trace it was queued under, and gets one when it
// has none.
func TestEventsKeepTheirTrace(t *testing.T) {
	t.Parallel()
	s := open(t, tempDB(t))
	s.SetNow(func() time.Time { return t0 })
	newest := func() trace.Context {
		t.Helper()
		rows, _, err := s.OutboxPage(ctx, Pending, Page{Limit: 1})
		if err != nil || len(rows) != 1 {
			t.Fatalf("outbox = %+v, %v", rows, err)
		}
		return rows[0].Trace
	}
	tr := trace.Context{TraceID: "4bf92f3577b34da6a3ce929d0e0e4736", SpanID: "00f067aa0ba902b7", Flags: "00"}

	u := observe("a", transition.Observation{"v": 1}, "bot", "other")
	u.Trace = tr
	if _, err := s.Apply(ctx, t0, Batch{Updates: []Update{u}}); err != nil {
		t.Fatal(err)
	}
	rows, _, err := s.OutboxPage(ctx, Pending, Page{Limit: 10})
	if err != nil || len(rows) != 2 || rows[0].Trace != tr || rows[1].Trace != tr {
		t.Fatalf("outbox = %+v (err %v), want both rows in %+v", rows, err, tr)
	}

	insert(t, s, Watch{ID: "w", Subject: "s", Spec: json.RawMessage(`{}`), Origin: OriginAPI, Interval: time.Minute, ExpiresAt: t0.Add(time.Hour)})
	failure := tr
	failure.SpanID = "00f067aa0ba902b8"
	if emitted, err := s.RecordPollFailure(ctx, PollFailure{WatchID: "w", Subject: "s", Started: t0, Permanent: true, Targets: []string{"bot"}, Trace: failure}); err != nil || !emitted {
		t.Fatalf("RecordPollFailure = %v, %v", emitted, err)
	}
	if got := newest(); got != failure {
		t.Fatalf("error wake in %+v, want %+v", got, failure)
	}

	s.SetNow(func() time.Time { return t0.Add(time.Hour) })
	expiry := tr
	expiry.SpanID = "00f067aa0ba902b9"
	if _, err := s.ExpireWatches(ctx, func(Watch) (ExpireResolution, error) {
		return ExpireResolution{Targets: []string{"bot"}, Trace: expiry}, nil
	}); err != nil {
		t.Fatal(err)
	}
	if got := newest(); got != expiry {
		t.Fatalf("expiry in %+v, want %+v", got, expiry)
	}

	enqueue(t, s, "b", 1, t0)
	if got := newest(); !got.Valid() || got.SpanID != "" {
		t.Fatalf("an update without a trace queued %+v, want a new trace without a parent", got)
	}
}

// Each watch keeps the trace of the newest delivery that nudged it until it has
// polled for it, whatever the other watches on the subject do.
func TestFoldTraceIsPerWatch(t *testing.T) {
	t.Parallel()
	setup := func(t *testing.T) (s *Store, fold func() (int64, trace.Context), want func(watch string, id int64, tc trace.Context)) {
		s = open(t, tempDB(t))
		s.SetNow(func() time.Time { return t0 })
		s.Unfold = unfoldBot
		for _, id := range []string{"w", "x"} {
			insert(t, s, Watch{ID: id, Subject: "s", Spec: json.RawMessage(`{}`), Origin: OriginAPI, Interval: time.Minute})
		}
		fold = func() (int64, trace.Context) {
			t.Helper()
			u := unfoldBot("hook", "s", transition.Observation{"v": 1}, t0)
			u.Fold, u.Trace = true, trace.New().Child()
			if _, err := s.Apply(ctx, t0, Batch{Route: "hook", Updates: []Update{u}}); err != nil {
				t.Fatal(err)
			}
			id, err := s.LastFold(ctx)
			if err != nil {
				t.Fatal(err)
			}
			return id, u.Trace
		}
		want = func(watch string, id int64, tc trace.Context) {
			t.Helper()
			if gotID, got, err := s.FoldTrace(ctx, watch); err != nil || gotID != id || got != tc {
				t.Fatalf("FoldTrace(%s) = %d, %+v, %v; want %d, %+v", watch, gotID, got, err, id, tc)
			}
		}
		return s, fold, want
	}
	must := func(t *testing.T, err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	none := trace.Context{}

	t.Run("spent by the watch's own poll", func(t *testing.T) {
		s, fold, want := setup(t)
		want("w", 0, none)
		id1, _ := fold()
		id2, tr2 := fold()
		want("w", id2, tr2)
		// A poll that began between the two covers only the first.
		_, err := s.Apply(ctx, t0, Batch{Poll: "w", Folded: id1, FoldTraced: id1})
		must(t, err)
		want("w", id2, tr2)
		_, err = s.Apply(ctx, t0, Batch{Poll: "w", Folded: id2, FoldTraced: id2})
		must(t, err)
		want("w", 0, none)
		want("x", id2, tr2) // The fold is gone, its trace is not.
		if c, err := s.Counts(ctx); err != nil || c.Folds != 0 {
			t.Fatalf("%d folds wait (err %v), want none", c.Folds, err)
		}
	})
	// A watch that may not poll for a delivery any more does not continue it.
	for name, stop := range map[string]func(*Store) error{
		"unwatched": func(s *Store) error { return s.DeleteWatch(ctx, "w") },
		"held":      func(s *Store) error { return s.RecordPoll(ctx, "w", t0, t0.Add(time.Hour), "rate limited") },
	} {
		t.Run(name, func(t *testing.T) {
			s, fold, want := setup(t)
			id, tr := fold()
			must(t, stop(s))
			want("w", 0, none)
			want("x", id, tr)
		})
	}
	t.Run("retargeted", func(t *testing.T) {
		s, fold, want := setup(t)
		w := configWatch("cfg", "s")
		must(t, s.Reconcile(ctx, []Route{{Name: "hook", Fold: true}}, []Watch{w}, t0))
		id, tr := fold()
		want("cfg", id, tr)
		w.ResetKey = "other"
		must(t, s.Reconcile(ctx, []Route{{Name: "hook", Fold: true}}, []Watch{w}, t0))
		want("cfg", 0, none)
		want("x", id, tr)
	})
}
