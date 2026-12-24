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
	rows, err := s.Outbox(ctx, "", 10)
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

	if tc, err := s.FoldTrace(ctx, "w", 1); err != nil || tc != (trace.Context{}) {
		t.Fatalf("FoldTrace = %+v, %v; want none", tc, err)
	}
	// Releasing the old fold gives its wake a trace of its own.
	if err := s.DeleteWatch(ctx, "w"); err != nil {
		t.Fatal(err)
	}
	if err := s.ResetOrphanedDeliveries(ctx, t0); err != nil {
		t.Fatal(err)
	}
	rows, err = s.Outbox(ctx, "", 1)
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
	s := open(t, tempDB(t))
	s.SetNow(func() time.Time { return t0 })
	newest := func() trace.Context {
		t.Helper()
		rows, err := s.Outbox(ctx, Pending, 1)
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
	rows, err := s.Outbox(ctx, Pending, 10)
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

func TestFoldTraceIsTheNewestTheWatchSaw(t *testing.T) {
	s := open(t, tempDB(t))
	s.Unfold = unfoldBot
	for _, id := range []string{"w", "x"} {
		insert(t, s, Watch{ID: id, Subject: "subject-" + id, Spec: json.RawMessage(`{}`), Origin: OriginAPI, Interval: time.Minute})
	}
	fold := func(subject string) (int64, trace.Context) {
		t.Helper()
		u := unfoldBot("hook", subject, transition.Observation{"v": 1}, t0)
		u.Fold, u.Trace = true, trace.New().Child()
		if res, err := s.Apply(ctx, t0, Batch{Route: "hook", Updates: []Update{u}}); err != nil || res.Nudged != 1 {
			t.Fatalf("fold = %+v, %v", res, err)
		}
		id, err := s.LastFold(ctx)
		if err != nil {
			t.Fatal(err)
		}
		return id, u.Trace
	}
	id1, tr1 := fold("subject-w")
	id2, tr2 := fold("subject-w")
	id3, tr3 := fold("subject-x")
	for _, tc := range []struct {
		watch string
		upTo  int64
		want  trace.Context
	}{
		{"w", id1, tr1}, {"w", id2, tr2}, {"w", id3, tr2}, {"x", id3, tr3}, {"x", id2, trace.Context{}}, {"w", 0, trace.Context{}},
	} {
		if got, err := s.FoldTrace(ctx, tc.watch, tc.upTo); err != nil || got != tc.want {
			t.Errorf("FoldTrace(%s, %d) = %+v, %v; want %+v", tc.watch, tc.upTo, got, err, tc.want)
		}
	}
}
