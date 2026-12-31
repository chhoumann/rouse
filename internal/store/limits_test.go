package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/chhoumann/rouse/internal/diagnostic"
)

// seedHistory adds n events with a delivered wake each, of subject "even" or
// "odd" by ID.
func seedHistory(t *testing.T, s *Store, n int, pad string) {
	t.Helper()
	for _, q := range []string{
		`WITH RECURSIVE seq(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM seq WHERE i < ?1)
		INSERT INTO events (id, stream, subject, kind, summary, transition, created_at)
		SELECT i, 's', iif(i % 2, 'odd', 'even'), 'substantive', ?2, '{"kind":"substantive","state":{}}', ?3 FROM seq`,
		`INSERT INTO outbox (event_id, stream, target, status, next_attempt_at, created_at, delivered_at)
		SELECT id, 's', 'bot', 'delivered', ?3, ?3, ?3 FROM events WHERE ?1 = ?1 AND ?2 = ?2`,
	} {
		if _, err := s.db.Exec(q, n, pad, ms(t0)); err != nil {
			t.Fatal(err)
		}
	}
}

// Pages neither repeat nor skip a row, also when rows come and go in between.
func TestPagesCoverEveryRowOnce(t *testing.T) {
	t.Parallel()
	s := open(t, tempDB(t))
	const n = 2500
	seedHistory(t, s, n, "")
	list := map[string]func(p Page) ([]int64, bool, error){
		"events": func(p Page) (ids []int64, more bool, err error) {
			rows, more, err := s.EventsPage(ctx, "", p)
			for _, r := range rows {
				ids = append(ids, r.ID)
			}
			return ids, more, err
		},
		"odd events": func(p Page) (ids []int64, more bool, err error) {
			rows, more, err := s.EventsPage(ctx, "odd", p)
			for _, r := range rows {
				ids = append(ids, r.ID)
			}
			return ids, more, err
		},
		"outbox": func(p Page) (ids []int64, more bool, err error) {
			rows, more, err := s.OutboxPage(ctx, Delivered, p)
			for _, r := range rows {
				ids = append(ids, r.ID)
			}
			return ids, more, err
		},
	}
	for name, page := range list {
		all, more, err := page(Page{})
		want := n
		if name == "odd events" {
			want = n / 2
		}
		if err != nil || more || len(all) != want {
			t.Fatalf("%s: %d rows without a limit, more %v, %v; want %d", name, len(all), more, err, want)
		}
		for _, limit := range []int{want - 1, want, 1100, 7} {
			var back, forth []int64
			for p := (Page{Limit: limit}); ; {
				ids, more, err := page(p)
				if err != nil || more && len(ids) != limit {
					t.Fatalf("%s: a page of %d has %d rows, %v", name, limit, len(ids), err)
				}
				back = append(back, ids...)
				if !more {
					break
				}
				p.Before = ids[len(ids)-1]
			}
			for p := (Page{Limit: limit, After: new(int64)}); ; {
				ids, more, err := page(p)
				if err != nil {
					t.Fatal(err)
				}
				forth = append(forth, ids...)
				if !more {
					break
				}
				p.After = &ids[len(ids)-1]
			}
			slices.Reverse(forth)
			if !slices.Equal(back, all) || !slices.Equal(forth, all) {
				t.Errorf("%s in pages of %d: %d rows back and %d forth, want the same %d", name, limit, len(back), len(forth), len(all))
			}
		}
		if ids, _, err := page(Page{Before: 10, After: new(int64(4)), Limit: 1}); err != nil || len(ids) != 1 || ids[0] != 5 {
			t.Errorf("%s between 4 and 10 starts with %v, %v", name, ids, err)
		}
	}
	first, _, _ := s.EventsPage(ctx, "", Page{Limit: 10})
	if _, err := s.db.Exec(`INSERT INTO events (stream, subject, kind, summary, transition, created_at) VALUES ('s', 's', 'k', '', '{}', 0)`); err != nil {
		t.Fatal(err)
	}
	if next, _, _ := s.EventsPage(ctx, "", Page{Limit: 10, Before: first[9].ID}); next[0].ID != first[9].ID-1 {
		t.Errorf("an event added between two pages moved the second to %d, want %d", next[0].ID, first[9].ID-1)
	}
}

// lock takes the write lock as another process would.
func lock(t *testing.T, path string) (unlock func()) {
	t.Helper()
	db, err := sql.Open("sqlite", sqliteDSN(path))
	if err != nil {
		t.Fatal(err)
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	return func() { tx.Rollback(); db.Close() }
}

// Only its context bounds how long a write waits for another process.
func TestWritesWaitForALockUntilTheirContextEnds(t *testing.T) {
	t.Parallel()
	path := tempDB(t)
	s := open(t, path)
	var updates []Update
	for _, stream := range []string{"a", "b", "c"} {
		updates = append(updates, observe(stream, map[string]any{"v": 1}, "bot"))
	}
	if _, err := s.Apply(ctx, t0, Batch{Updates: updates}); err != nil {
		t.Fatal(err)
	}
	var claims []*Claim
	for range 2 {
		claim, err := s.Claim(ctx, "bot", t0, false)
		if err != nil || claim == nil {
			t.Fatal(claim, err)
		}
		claims = append(claims, claim)
	}
	pending, _, err := s.OutboxPage(ctx, Pending, Page{})
	if err != nil || len(pending) != 1 {
		t.Fatal(pending, err)
	}
	unlock := lock(t, path)

	for name, write := range map[string]func(context.Context) error{
		"transaction":      func(ctx context.Context) error { _, err := s.Claim(ctx, "bot", t0, false); return err },
		"statement":        func(ctx context.Context) error { return s.Retry(ctx, pending[0].ID, t0) },
		"delivery outcome": func(ctx context.Context) error { return s.Delivered(ctx, claims[0], t0) },
	} {
		// Each has a context of its own, since one that has ended already waits for
		// nothing. It outlasts a busyRound, so the write has to try again.
		short, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
		began := time.Now()
		if err := write(short); err == nil || short.Err() == nil || time.Since(began) > 3*time.Second {
			t.Errorf("%s: returned %v after %s, want an error soon after 500ms", name, err, time.Since(began))
		}
		cancel()
	}

	done := make(chan error, 1)
	go func() {
		_, err := s.Apply(ctx, t0, Batch{Updates: []Update{observe("late", map[string]any{"v": 1}, "bot")}})
		done <- err
	}()
	select {
	case err := <-done:
		t.Fatalf("a write ended under another process's lock: %v", err)
	case <-time.After(5500 * time.Millisecond): // It used to give up after 5 seconds.
	}
	unlock()
	if err := <-done; err != nil {
		t.Fatalf("the write failed after the lock was gone: %v", err)
	}
	// With nothing in the way, an outcome lands though its context has ended.
	expired, cancel := context.WithTimeout(ctx, 0)
	defer cancel()
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	for i, ended := range []context.Context{expired, canceled} {
		if err := s.Delivered(ended, claims[i], t0); err != nil {
			t.Errorf("%v: %v", ended.Err(), err)
		}
	}
	if rows, _, _ := s.OutboxPage(ctx, Delivered, Page{}); len(rows) != 2 {
		t.Fatalf("%d delivered rows, want 2", len(rows))
	}
}

func TestPruneToSize(t *testing.T) {
	t.Parallel()
	s := open(t, tempDB(t))
	const n = 2000
	seedHistory(t, s, n, strings.Repeat("x", 4000))
	// The oldest event still has a wake to deliver.
	if _, err := s.db.Exec(`UPDATE outbox SET status = 'pending', delivered_at = 0 WHERE event_id = 1`); err != nil {
		t.Fatal(err)
	}
	st, full, err := s.PruneToSize(ctx, 1<<40)
	if err != nil || st != (PruneStats{}) || full < n*4000 {
		t.Fatalf("under the budget: %+v, %d used, %v", st, full, err)
	}
	st, used, err := s.PruneToSize(ctx, full/2)
	if err != nil || used > full/2 || used < full/2-20_000 {
		t.Fatalf("pruned to %d of %d, want %d: %v", used, full, full/2, err)
	}
	left, _, err := s.EventsPage(ctx, "", Page{})
	if err != nil {
		t.Fatal(err)
	}
	if int64(len(left)) != n-st.Events || st.Events != st.Outbox || left[0].ID != n || left[len(left)-1].ID != 1 || left[len(left)-2].ID != st.Events+2 {
		t.Fatalf("%+v left %d events, from %d over %d to %d; want the newest and the first", st, len(left), left[0].ID, left[len(left)-2].ID, left[len(left)-1].ID)
	}
	if _, used, err = s.PruneToSize(ctx, 1); err != nil || used <= 1 {
		t.Fatalf("%d used, %v", used, err)
	}
	if left, _, _ = s.EventsPage(ctx, "", Page{}); len(left) != 1 || left[0].ID != 1 {
		t.Fatalf("an impossible budget left %d events, want the one with a pending wake", len(left))
	}
}

// v9 is the schema that v9 databases in use have.
func TestUpgradeFromV9(t *testing.T) {
	t.Parallel()
	path := tempDB(t)
	raw, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	seed := append(slices.Clone(migrations[:9]), `PRAGMA user_version = 9`)
	for id, policy := range map[string]string{"zero": `{"max_noisy_wakes":0}`, "two": `{"max_noisy_wakes":2}`, "omitted": `{}`} {
		seed = append(seed, fmt.Sprintf(`INSERT INTO watches (id, subject, spec, origin, status, interval_ms, next_poll_at, last_poll_at, created_at)
			VALUES ('%s', 's', '{"policy":%s}', 'api', 'active', 60000, 5, 4000, 1)`, id, policy))
	}
	seed = append(seed,
		`UPDATE watches SET consecutive_failures = 3, last_error = 'boom' WHERE id = 'two'`,
		`INSERT INTO events (id, stream, subject, kind, summary, transition, created_at) VALUES (7, 'x', 's', 'noisy', 'old', '{}', 1)`,
		`INSERT INTO outbox (event_id, stream, target, status, next_attempt_at, created_at) VALUES (7, 'x', 'bot', 'pending', 1, 1)`,
		`INSERT INTO seen_deliveries VALUES ('r', 'd', 1)`)
	for _, q := range seed {
		if _, err := raw.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	raw.Close()

	for range 2 { // The second open finds nothing to migrate.
		s, err := Open(path)
		if err != nil {
			t.Fatal(err)
		}
		var version, since, healthy int
		if err := s.db.QueryRow(`SELECT user_version, (SELECT failing_since FROM watches WHERE id = 'two'), (SELECT SUM(failing_since) FROM watches WHERE id != 'two') FROM pragma_user_version`).Scan(&version, &since, &healthy); err != nil {
			t.Fatal(err)
		}
		if version != 10 || since != 4000 || healthy != 0 {
			t.Fatalf("version %d, failing since %d, and %d for the healthy ones; want 10, 4000 and 0", version, since, healthy)
		}
		for id, want := range map[string]string{"zero": `{"policy":{"max_noisy_wakes":0}}`, "two": `{"policy":{"max_noisy_wakes":2}}`, "omitted": `{"policy":{}}`} {
			if w, err := s.Watch(ctx, id); err != nil || string(w.Spec) != want {
				t.Errorf("%s: %s, %v; want %s", id, w.Spec, err, want)
			}
		}
		if rows, _, err := s.OutboxPage(ctx, Pending, Page{}); err != nil || len(rows) != 1 || rows[0].Summary != "old" {
			t.Errorf("outbox = %+v, %v", rows, err)
		}
		if _, err := s.Apply(ctx, t0, Batch{Route: "r", DeliveryID: "d"}); !errors.Is(err, ErrDuplicate) {
			t.Errorf("a delivery seen before the upgrade: %v", err)
		}
		s.Close()
	}
}

func TestOutageByDuration(t *testing.T) {
	t.Parallel()
	s := open(t, tempDB(t))
	now := t0
	s.SetNow(func() time.Time { return now })
	insert(t, s, Watch{ID: "w", Subject: "s", Spec: []byte(`{}`), Origin: OriginAPI, Interval: time.Minute, CreatedAt: t0})
	fail := func(at time.Duration) bool {
		t.Helper()
		now = t0.Add(at)
		woke, err := s.RecordPollFailure(ctx, PollFailure{WatchID: "w", Subject: "s", Started: now, ErrMsg: "down", OutageAfter: 10 * time.Minute, Targets: []string{"bot"}})
		if err != nil {
			t.Fatal(err)
		}
		return woke
	}
	recover := func(at time.Duration) {
		t.Helper()
		now = t0.Add(at)
		if _, err := s.Apply(ctx, now, Batch{Poll: "w"}); err != nil {
			t.Fatal(err)
		}
	}
	var woke []time.Duration
	for at := time.Duration(0); at < 30*time.Minute; at += time.Minute {
		if at == 5*time.Minute {
			recover(at) // Which starts the count over.
			continue
		}
		if fail(at) {
			woke = append(woke, at)
		}
	}
	if len(woke) != 1 || woke[0] != 16*time.Minute {
		t.Errorf("woke at %v, want once, 10 minutes after failing from minute 6", woke)
	}
	recover(time.Hour)
	if fail(61*time.Minute) || !fail(71*time.Minute) {
		t.Error("the next outage did not wake after its own 10 minutes")
	}
}

func TestPollErrorsKeepTheSharedDiagnosticBound(t *testing.T) {
	t.Parallel()
	s := open(t, tempDB(t))
	insert(t, s, Watch{ID: "w", Subject: "s", Spec: []byte(`{}`), Origin: OriginAPI, Interval: time.Minute, CreatedAt: t0})
	msg := strings.Repeat("€", 5000)
	if err := s.RecordPoll(ctx, "w", t0, t0, msg); err != nil {
		t.Fatal(err)
	}
	if w, _ := s.Watch(ctx, "w"); w.LastError != diagnostic.Truncate(msg) || !strings.HasSuffix(w.LastError, diagnostic.Truncated) || len(w.LastError) < 4000 {
		t.Errorf("last_error keeps %d bytes", len(w.LastError))
	}
}

// A database one page over its budget loses its oldest event and no other.
func TestPruneToSizeStopsAtTheFirstEventThatFits(t *testing.T) {
	t.Parallel()
	s := open(t, tempDB(t))
	const n = 20
	seedHistory(t, s, n, strings.Repeat("x", 100_000))
	_, full, err := s.PruneToSize(ctx, 1<<40)
	if err != nil {
		t.Fatal(err)
	}
	var page int64
	if err := s.db.QueryRow(`PRAGMA page_size`).Scan(&page); err != nil {
		t.Fatal(err)
	}
	st, used, err := s.PruneToSize(ctx, full-page)
	if err != nil || st != (PruneStats{Outbox: 1, Events: 1}) || used > full-page {
		t.Errorf("one page over the budget: %+v, %d of %d used, %v; want one event and its wake gone", st, used, full, err)
	}
	events, _, err := s.EventsPage(ctx, "", Page{})
	if err != nil {
		t.Fatal(err)
	}
	wakes, _, err := s.OutboxPage(ctx, "", Page{})
	if err != nil {
		t.Fatal(err)
	}
	if len(events) != n-1 || len(wakes) != n-1 {
		t.Fatalf("%d events and %d wakes left, want %d of each", len(events), len(wakes), n-1)
	}
	slices.SortFunc(wakes, func(a, b OutboxRow) int { return int(b.EventID - a.EventID) })
	for i := range events {
		if want := int64(n - i); events[i].ID != want || wakes[i].EventID != want {
			t.Errorf("event %d and a wake for %d left, want %d", events[i].ID, wakes[i].EventID, want)
		}
	}
}

// Forgetting many delivery IDs lets other writers in between.
func TestPruneDeliveriesTakesTurns(t *testing.T) {
	t.Parallel()
	s := open(t, tempDB(t))
	const old = 100_000
	if _, err := s.db.Exec(`WITH RECURSIVE seq(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM seq WHERE i < ?)
		INSERT INTO seen_deliveries SELECT 'r', 'd' || i, iif(i <= ?, 1, 5000) FROM seq`, old+5, old); err != nil {
		t.Fatal(err)
	}
	type result struct {
		n   int64
		err error
	}
	done := make(chan result, 1)
	go func() {
		n, err := s.PruneDeliveries(ctx, time.UnixMilli(5000))
		done <- result{n, err}
	}()
	// How many IDs a writer finds left tells whether it got in between.
	between := 0
	for i := 0; ; i++ {
		var left int
		if err := s.tx(ctx, func(tx *sql.Tx) error {
			return tx.QueryRow(`SELECT COUNT(*) FROM seen_deliveries`).Scan(&left)
		}); err != nil {
			t.Fatal(err)
		}
		if left > 5 && left < old {
			between++
		}
		select {
		case r := <-done:
			if r.err != nil || r.n != old {
				t.Fatalf("forgot %d, %v; want %d", r.n, r.err, old)
			}
			if between < 5 {
				t.Errorf("a writer got in %d times", between)
			}
			return
		default:
		}
	}
}

func TestNextPollAtSkipsWatchesPastTheirDeadline(t *testing.T) {
	t.Parallel()
	s := open(t, tempDB(t))
	s.SetNow(func() time.Time { return t0 })
	add := func(id string, next, expires time.Time) {
		insert(t, s, Watch{ID: id, Subject: id, Spec: []byte(`{}`), Origin: OriginAPI, Interval: time.Minute, NextPollAt: next, ExpiresAt: expires, CreatedAt: t0.Add(-time.Hour)})
	}
	add("late", t0.Add(time.Minute), t0.Add(2*time.Minute))
	now := t0.Add(2 * time.Minute)
	if at, ok, err := s.NextPollAt(ctx, now); err != nil || ok {
		t.Errorf("the next poll is one that nothing will claim: %v, %v", at, err)
	}
	add("healthy", t0.Add(time.Hour), time.Time{})
	if at, ok, err := s.NextPollAt(ctx, now); err != nil || !ok || !at.Equal(t0.Add(time.Hour)) {
		t.Errorf("next poll at %v, %v, %v", at, ok, err)
	}
}
