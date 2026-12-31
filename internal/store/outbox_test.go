package store

import (
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/chhoumann/rouse/internal/transition"
)

func enqueueFor(t *testing.T, s *Store, stream string, targets []string, v int, at time.Time) {
	t.Helper()
	if _, err := s.Apply(ctx, at, Batch{Updates: []Update{{
		Stream: stream, Subject: stream, Targets: targets,
		Eval: func(prev transition.Snapshot) (transition.Snapshot, *transition.Transition, error) {
			return transition.Evaluate(prev, transition.Observation{"v": v}, statusPolicy, at)
		},
	}}}); err != nil {
		t.Fatal(err)
	}
}

func enqueue(t *testing.T, s *Store, stream string, v int, at time.Time) {
	t.Helper()
	enqueueFor(t, s, stream, []string{"bot"}, v, at)
}

func stateV(t *testing.T, r OutboxRow) string {
	t.Helper()
	var tr transition.Transition
	if err := transition.Decode(r.Transition, &tr); err != nil {
		t.Fatal(err)
	}
	return transition.String(tr.State["v"])
}

func TestClaimIsFIFOPerStreamAndIsolatedPerTarget(t *testing.T) {
	t.Parallel()
	s := open(t, tempDB(t))
	enqueueFor(t, s, "a", []string{"bot", "other"}, 1, t0)
	enqueueFor(t, s, "a", []string{"bot", "other"}, 2, t0)
	enqueueFor(t, s, "b", []string{"bot"}, 1, t0)

	c1, _ := s.Claim(ctx, "bot", t0, false)
	c2, _ := s.Claim(ctx, "bot", t0, false)
	if c1 == nil || c2 == nil || c1.Stream != "a" || c2.Stream != "b" {
		t.Fatalf("claims = %+v, %+v; want a's first row, then b (a's second waits)", c1, c2)
	}
	if c3, _ := s.Claim(ctx, "bot", t0, false); c3 != nil {
		t.Fatal("claimed a's second row while its first was in flight")
	}
	// Another target for the same stream is independent.
	other1, err := s.Claim(ctx, "other", t0, false)
	if err != nil || other1 == nil || other1.Rows[0].Target != "other" || stateV(t, other1.Rows[0]) != "1" {
		t.Fatalf("other target claim = %+v (err %v), want a's v=1 for other", other1, err)
	}
	if err := s.Delivered(ctx, c1, t0); err != nil {
		t.Fatal(err)
	}
	c3, _ := s.Claim(ctx, "bot", t0, false)
	if c3 == nil || stateV(t, c3.Rows[0]) != "2" {
		t.Fatal("a's second row did not follow its first")
	}
}

func TestClaimCoalescesBacklogAndPreservesNewArrivals(t *testing.T) {
	t.Parallel()
	s := open(t, tempDB(t))
	for v := 1; v <= 3; v++ {
		enqueue(t, s, "a", v, t0)
	}
	c, err := s.Claim(ctx, "bot", t0, true)
	if err != nil || c == nil || c.Stream != "a" || c.Target != "bot" || len(c.Rows) != 3 || stateV(t, c.Rows[2]) != "3" {
		t.Fatalf("coalesced claim = %+v (err %v), want 3 rows ending at v=3", c, err)
	}
	// A new row arriving while c is in flight must stay pending after Delivered.
	enqueue(t, s, "a", 4, t0)
	if err := s.Delivered(ctx, c, t0); err != nil {
		t.Fatal(err)
	}
	if rows, _, _ := s.OutboxPage(ctx, Delivered, Page{Limit: 10}); len(rows) != 3 {
		t.Fatalf("%d rows delivered, want 3", len(rows))
	}
	pending, _, _ := s.OutboxPage(ctx, Pending, Page{Limit: 10})
	if len(pending) != 1 || stateV(t, pending[0]) != "4" {
		t.Fatalf("pending rows = %+v, want v=4 untouched", pending)
	}
}

func TestClaimUpdatesDoNotTouchNewlyArrivedPendingRows(t *testing.T) {
	t.Parallel()
	later := t0.Add(time.Minute)
	retryAt := t0.Add(5 * time.Minute)
	for _, op := range []string{"delivered", "failed", "release"} {
		t.Run(op, func(t *testing.T) {
			s := open(t, tempDB(t))
			enqueue(t, s, "a", 1, t0)
			c, err := s.Claim(ctx, "bot", t0, false)
			if err != nil || c == nil {
				t.Fatalf("claim: %+v %v", c, err)
			}
			// Enqueue a second row on the same (stream, target) while row 1 is delivering.
			enqueue(t, s, "a", 2, later)

			switch op {
			case "delivered":
				err = s.Delivered(ctx, c, later)
			case "failed":
				err = s.Failed(ctx, c, retryAt, 1, time.Time{}, "boom")
			case "release":
				err = s.Release(ctx, c, retryAt)
			}
			if err != nil {
				t.Fatal(err)
			}

			pending, _, err := s.OutboxPage(ctx, Pending, Page{Limit: 10})
			if err != nil {
				t.Fatal(err)
			}
			var row2 *OutboxRow
			for i := range pending {
				if stateV(t, pending[i]) == "2" {
					row2 = &pending[i]
				}
			}
			if row2 == nil {
				t.Fatalf("newly arrived row 2 not pending after %s: %+v", op, pending)
			}
			if row2.Attempts != 0 || row2.LastError != "" || !row2.NextAttemptAt.Equal(later) {
				t.Fatalf("newly arrived row 2 mutated by %s: %+v", op, *row2)
			}
		})
	}
}

func TestCrashRecoveryAndDeadLetter(t *testing.T) {
	t.Parallel()
	path := tempDB(t)
	s := open(t, path)
	enqueue(t, s, "a", 1, t0)
	if c, _ := s.Claim(ctx, "bot", t0, false); c == nil {
		t.Fatal("nothing claimed")
	}
	s.Close()

	// Reopening leaves orphaned delivering rows blocked until ResetOrphanedDeliveries runs.
	s = open(t, path)
	if c, _ := s.Claim(ctx, "bot", t0.Add(time.Hour), false); c != nil {
		t.Fatal("reclaimed a delivering row before orphan reset")
	}
	if err := s.ResetOrphanedDeliveries(ctx, t0.Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	c, _ := s.Claim(ctx, "bot", t0.Add(time.Second), false)
	if c == nil || c.Rows[0].Attempts != 2 {
		t.Fatalf("after orphan reset: %+v, want the row on attempt 2", c)
	}
	if err := s.Failed(ctx, c, t0.Add(2*time.Minute), 2, time.Time{}, "boom"); err != nil {
		t.Fatal(err)
	}
	dead, _, _ := s.OutboxPage(ctx, Dead, Page{Limit: 10})
	if len(dead) != 1 || dead[0].LastError != "boom" {
		t.Fatalf("dead rows = %+v", dead)
	}
	if err := s.Retry(ctx, dead[0].ID, t0); err != nil {
		t.Fatal(err)
	}
	if c, _ := s.Claim(ctx, "bot", t0.Add(2*time.Minute), false); c == nil || c.Rows[0].Attempts != 1 {
		t.Fatal("retried row was not claimable with a fresh budget")
	}
}

type outcome int

const (
	outcomeDelivered outcome = iota
	outcomeFailed
	outcomeCrash
)

func TestOutboxSurvivesCrashes(t *testing.T) {
	t.Parallel()
	targets := []string{"bot", "other"}
	for seed := range uint64(30) {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			t.Parallel()
			rng := rand.New(rand.NewPCG(seed, 7))
			path := tempDB(t)
			s := open(t, path)
			now := t0
			coalesceByTarget := map[string]bool{
				"bot":   rng.IntN(2) == 0,
				"other": rng.IntN(2) == 0,
			}

			type key struct{ stream, target string }
			newestEvent := map[key]int64{}
			type eventTarget struct {
				eventID int64
				target  string
			}
			var expected []eventTarget
			deliveredEventTargets := map[eventTarget]bool{}
			deliveredRowIDs := map[int64]bool{}
			value := 0

			enq := func() {
				stream := []string{"a", "b"}[rng.IntN(2)]
				value++
				enqueueFor(t, s, stream, targets, value, now)
				evs, _, _ := s.EventsPage(ctx, stream, Page{Limit: 1})
				for _, tgt := range targets {
					newestEvent[key{stream, tgt}] = evs[0].ID
					expected = append(expected, eventTarget{evs[0].ID, tgt})
				}
			}
			deliver := func(tgt string, o outcome) {
				coalesce := coalesceByTarget[tgt]
				c, err := s.Claim(ctx, tgt, now, coalesce)
				if err != nil {
					t.Fatal(err)
				}
				if c == nil {
					return
				}
				for _, r := range c.Rows {
					if deliveredRowIDs[r.ID] {
						t.Fatalf("row %d handed out again after delivery", r.ID)
					}
				}
				last := c.Rows[len(c.Rows)-1]
				if coalesce && last.EventID != newestEvent[key{c.Stream, tgt}] {
					t.Fatalf("coalesced delivery for %s ends at event %d, newest is %d", tgt, last.EventID, newestEvent[key{c.Stream, tgt}])
				}
				switch o {
				case outcomeDelivered:
					if err := s.Delivered(ctx, c, now); err != nil {
						t.Fatal(err)
					}
					for _, r := range c.Rows {
						deliveredRowIDs[r.ID] = true
						deliveredEventTargets[eventTarget{r.EventID, tgt}] = true
					}
				case outcomeFailed:
					if err := s.Failed(ctx, c, now.Add(time.Duration(rng.IntN(3))*time.Second), 1000, time.Time{}, "down"); err != nil {
						t.Fatal(err)
					}
				case outcomeCrash:
					s.Close()
					s = open(t, path)
					if err := s.ResetOrphanedDeliveries(ctx, now); err != nil {
						t.Fatal(err)
					}
				}
			}

			for range 150 {
				tgt := targets[rng.IntN(len(targets))]
				switch rng.IntN(5) {
				case 0, 1:
					enq()
				case 2:
					deliver(tgt, outcome(rng.IntN(3)))
				case 3:
					deliver(tgt, outcomeDelivered)
				default:
					now = now.Add(time.Duration(rng.IntN(90)) * time.Second)
				}
			}
			undelivered := func() bool {
				var left bool
				if err := s.db.QueryRow(`SELECT EXISTS (SELECT 1 FROM outbox WHERE status != ?)`, Delivered).Scan(&left); err != nil {
					t.Fatal(err)
				}
				return left
			}
			for i := 0; undelivered(); i++ {
				if i == len(expected)+1 {
					t.Fatal("queue did not drain")
				}
				now = now.Add(time.Minute)
				for _, tgt := range targets {
					deliver(tgt, outcomeDelivered)
				}
			}
			for _, et := range expected {
				if !deliveredEventTargets[et] {
					t.Fatalf("event %d for target %s was never delivered", et.eventID, et.target)
				}
			}
		})
	}
}

func TestOutboxRowCarriesEventData(t *testing.T) {
	t.Parallel()
	s := open(t, tempDB(t))
	u := observe("watch:w1", transition.Observation{"v": 1}, "bot")
	u.Subject, u.Args = "acme/app#1", map[string]string{"session": "s1"}
	if _, err := s.Apply(ctx, t0, Batch{Updates: []Update{u}}); err != nil {
		t.Fatal(err)
	}
	c, _ := s.Claim(ctx, "bot", t0, false)
	r := c.Rows[0]
	var tr map[string]any
	if err := json.Unmarshal(r.Transition, &tr); err != nil || tr["kind"] != "initial" {
		t.Fatalf("transition = %s", r.Transition)
	}
	if r.Subject != "acme/app#1" || r.Args["session"] != "s1" || r.Summary != "acme/app#1: first observation" {
		t.Fatalf("row = %+v", r)
	}
}

// A retrying head blocks the rows behind it, so the next attempt is the head's
// retry time, not a blocked row's: otherwise the worker spins until then.
func TestNextAttemptAtWaitsForTheBlockedHead(t *testing.T) {
	t.Parallel()
	s := open(t, tempDB(t))
	enqueue(t, s, "a", 1, t0)
	c, _ := s.Claim(ctx, "bot", t0, false)
	retry := t0.Add(5 * time.Minute)
	if err := s.Failed(ctx, c, retry, 10, time.Time{}, "down"); err != nil {
		t.Fatal(err)
	}
	enqueue(t, s, "a", 2, t0.Add(time.Second))
	// A due row for another target must not affect bot's NextAttemptAt.
	enqueueFor(t, s, "b", []string{"other"}, 1, t0)

	now := t0.Add(2 * time.Second)
	if c, _ := s.Claim(ctx, "bot", now, false); c != nil {
		t.Fatal("claimed a row behind a retrying head")
	}
	at, ok, err := s.NextAttemptAt(ctx, "bot")
	if err != nil || !ok || !at.Equal(retry) {
		t.Fatalf("next attempt = %v (ok %v, err %v), want the head's retry at %v", at, ok, err, retry)
	}
}

// Coalescing and completing a large backlog uses O(1) SQL parameters rather
// than binding one variable per row.
func TestCoalescedClaimHasNoRowLimit(t *testing.T) {
	t.Parallel()
	s := open(t, tempDB(t))
	const n = 1500
	if _, err := s.db.Exec(`
		WITH RECURSIVE seq(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM seq WHERE i < ?)
		INSERT INTO events (id, stream, subject, kind, summary, transition, created_at)
		SELECT i, 'a', 'a', 'substantive', 'v' || i, '{"kind":"substantive","state":{}}', 0 FROM seq`, n); err != nil {
		t.Fatal(err)
	}
	if _, err := s.db.Exec(`INSERT INTO outbox (event_id, stream, target, status, next_attempt_at, created_at)
		SELECT id, 'a', 'bot', 'pending', 0, 0 FROM events`); err != nil {
		t.Fatal(err)
	}
	c, err := s.Claim(ctx, "bot", t0, true)
	if err != nil || c == nil || len(c.Rows) != n {
		t.Fatalf("coalesced claim of %d rows: err %v", n, err)
	}
	if err := s.Delivered(ctx, c, t0); err != nil {
		t.Fatal(err)
	}
	var left int
	s.db.QueryRow(`SELECT COUNT(*) FROM outbox WHERE status != ?`, Delivered).Scan(&left)
	if left != 0 {
		t.Fatalf("%d rows left undelivered", left)
	}
}

func TestDeliveredFailedReleaseRejectEmptyClaim(t *testing.T) {
	t.Parallel()
	s := open(t, tempDB(t))
	enqueue(t, s, "a", 1, t0)
	enqueue(t, s, "b", 1, t0)
	c, err := s.Claim(ctx, "bot", t0, false)
	if err != nil || c == nil {
		t.Fatalf("claim: %+v %v", c, err)
	}
	if err := s.Failed(ctx, c, t0.Add(time.Minute), 1, time.Time{}, "boom"); err != nil {
		t.Fatal(err)
	}
	// Also keep one row actively delivering to ensure empty claims cannot mutate it.
	inFlight, err := s.Claim(ctx, "bot", t0, false)
	if err != nil || inFlight == nil {
		t.Fatalf("claim b: %+v %v", inFlight, err)
	}

	for _, bad := range []*Claim{nil, {}, {Stream: "b"}, {Target: "bot"}, {Rows: inFlight.Rows}} {
		if err := s.Delivered(ctx, bad, t0); err == nil {
			t.Errorf("Delivered(%#v) succeeded, want error", bad)
		}
		if err := s.Failed(ctx, bad, t0.Add(time.Minute), 1, time.Time{}, "bad"); err == nil {
			t.Errorf("Failed(%#v) succeeded, want error", bad)
		}
		if err := s.Release(ctx, bad, t0); err == nil {
			t.Errorf("Release(%#v) succeeded, want error", bad)
		}
		if _, _, err := s.Drop(ctx, bad, sole, "gone"); err == nil {
			t.Errorf("Drop(%#v) succeeded, want error", bad)
		}
	}

	delivering, _, err := s.OutboxPage(ctx, Delivering, Page{Limit: 10})
	if err != nil || len(delivering) != 1 || delivering[0].LastError != "" {
		t.Fatalf("delivering rows mutated by empty claim: %+v (err %v)", delivering, err)
	}
	dead, _, err := s.OutboxPage(ctx, Dead, Page{Limit: 10})
	if err != nil || len(dead) != 1 || dead[0].LastError != "boom" {
		t.Fatalf("dead rows mutated by empty claim: %+v (err %v)", dead, err)
	}
}

func TestRetryWhileNewerRowDeliveringDoesNotSpinOrSteal(t *testing.T) {
	t.Parallel()
	for _, coalesce := range []bool{false, true} {
		t.Run(fmt.Sprintf("coalesce=%v", coalesce), func(t *testing.T) {
			s := open(t, tempDB(t))
			enqueue(t, s, "a", 1, t0)
			enqueue(t, s, "a", 2, t0)

			// Dead-letter row 1.
			c1, err := s.Claim(ctx, "bot", t0, false)
			if err != nil || c1 == nil || stateV(t, c1.Rows[0]) != "1" {
				t.Fatalf("claim row 1: %+v %v", c1, err)
			}
			row1ID := c1.Rows[0].ID
			if err := s.Failed(ctx, c1, t0.Add(time.Minute), 1, time.Time{}, "boom"); err != nil {
				t.Fatal(err)
			}

			// Claim row 2 so it is currently delivering.
			c2, err := s.Claim(ctx, "bot", t0, false)
			if err != nil || c2 == nil || stateV(t, c2.Rows[0]) != "2" {
				t.Fatalf("claim row 2: %+v %v", c2, err)
			}

			// Retry row 1 while row 2 is still delivering.
			now := t0.Add(time.Minute)
			if err := s.Retry(ctx, row1ID, now); err != nil {
				t.Fatal(err)
			}

			if stolen, err := s.Claim(ctx, "bot", now, coalesce); err != nil || stolen != nil {
				t.Fatalf("Claim bypassed in-flight delivery: %+v (err %v)", stolen, err)
			}
			// NextAttemptAt must exclude the blocked stream so the worker does not spin.
			if at, ok, err := s.NextAttemptAt(ctx, "bot"); err != nil || ok {
				t.Fatalf("NextAttemptAt = %v (ok %v, err %v), want ok=false while stream has delivering row", at, ok, err)
			}

			// Row 2's original delivery completes cleanly.
			if err := s.Delivered(ctx, c2, now); err != nil {
				t.Fatal(err)
			}
			// Now row 1 is immediately claimable.
			c1Retry, err := s.Claim(ctx, "bot", now, coalesce)
			if err != nil || c1Retry == nil || len(c1Retry.Rows) != 1 || c1Retry.Rows[0].ID != row1ID {
				t.Fatalf("claim row 1 after row 2 delivered: %+v (err %v)", c1Retry, err)
			}
		})
	}
}

func TestFailUnknownTargets(t *testing.T) {
	t.Parallel()
	s := open(t, tempDB(t))
	enqueueFor(t, s, "a", []string{"known", "gone1", "gone2"}, 1, t0)
	// Deliver one row for gone1 before removing it, to verify delivered rows are untouched.
	c, err := s.Claim(ctx, "gone1", t0, false)
	if err != nil || c == nil {
		t.Fatalf("claim gone1: %+v %v", c, err)
	}
	if err := s.Delivered(ctx, c, t0); err != nil {
		t.Fatal(err)
	}
	enqueueFor(t, s, "a", []string{"gone1"}, 2, t0)

	failed, err := s.FailUnknownTargets(ctx, []string{"known"}, t0)
	if err != nil || len(failed) != 2 {
		t.Fatalf("FailUnknownTargets = %+v, %v; want 2 rows, nil", failed, err)
	}
	for _, r := range failed {
		if !r.Trace.Valid() || !r.CreatedAt.Equal(t0) {
			t.Fatalf("failed row = %+v, want its trace and creation time", r)
		}
	}
	pending, _, _ := s.OutboxPage(ctx, Pending, Page{Limit: 10})
	if len(pending) != 1 || pending[0].Target != "known" {
		t.Fatalf("pending = %+v, want only known", pending)
	}
	dead, _, _ := s.OutboxPage(ctx, Dead, Page{Limit: 10})
	if len(dead) != 2 {
		t.Fatalf("dead = %+v, want 2 rows", dead)
	}
	for _, r := range dead {
		wantErr := fmt.Sprintf("no target named %q in config", r.Target)
		if r.LastError != wantErr {
			t.Fatalf("dead row for %s has last_error %q, want %q", r.Target, r.LastError, wantErr)
		}
	}
	delivered, _, _ := s.OutboxPage(ctx, Delivered, Page{Limit: 10})
	if len(delivered) != 1 || delivered[0].Target != "gone1" {
		t.Fatalf("delivered rows modified: %+v", delivered)
	}

	// Empty knownTargets dead-letters remaining pending rows.
	failed, err = s.FailUnknownTargets(ctx, nil, t0)
	if err != nil || len(failed) != 1 {
		t.Fatalf("FailUnknownTargets(nil) = %+v, %v; want 1 row, nil", failed, err)
	}
}

func TestConcurrentClaimsPreserveFIFOAndMutualExclusion(t *testing.T) {
	t.Parallel()
	for _, coalesce := range []bool{false, true} {
		t.Run(fmt.Sprintf("coalesce=%v", coalesce), func(t *testing.T) {
			s := open(t, tempDB(t))
			targets := []string{"t1", "t2", "t3"}
			streams := []string{"s1", "s2", "s3"}
			const perStream = 15

			for _, stream := range streams {
				for v := 1; v <= perStream; v++ {
					enqueueFor(t, s, stream, targets, v, t0)
				}
			}
			totalRows := len(targets) * len(streams) * perStream

			type key struct{ stream, target string }
			var mu sync.Mutex
			inFlight := map[key]bool{}
			lastDelivered := map[key]int{}
			deliveredRows := map[int64]bool{}
			var errCh = make(chan error, 32)

			var wg sync.WaitGroup
			// Run 3 competing claimers per target (9 concurrent goroutines total).
			for _, tgt := range targets {
				for range 3 {
					wg.Add(1)
					go func() {
						defer wg.Done()
						for {
							c, err := s.Claim(ctx, tgt, t0, coalesce)
							if err != nil {
								errCh <- fmt.Errorf("claim %s: %w", tgt, err)
								return
							}
							if c == nil {
								// Check if all rows for this target are done.
								mu.Lock()
								done := true
								for _, st := range streams {
									if lastDelivered[key{st, tgt}] < perStream {
										done = false
										break
									}
								}
								mu.Unlock()
								if done {
									return
								}
								time.Sleep(time.Millisecond)
								continue
							}
							k := key{c.Stream, tgt}
							mu.Lock()
							if inFlight[k] {
								mu.Unlock()
								errCh <- fmt.Errorf("concurrent in-flight claim for %+v", k)
								return
							}
							inFlight[k] = true
							mu.Unlock()

							// Brief yield to maximize overlap across goroutines.
							time.Sleep(time.Millisecond)

							mu.Lock()
							prev := lastDelivered[k]
							for _, r := range c.Rows {
								if deliveredRows[r.ID] {
									mu.Unlock()
									errCh <- fmt.Errorf("duplicate delivery of row %d", r.ID)
									return
								}
								v, err := strconv.Atoi(stateV(t, r))
								if err != nil {
									mu.Unlock()
									errCh <- err
									return
								}
								if v <= prev {
									mu.Unlock()
									errCh <- fmt.Errorf("FIFO violation on %+v: got v=%d after %d", k, v, prev)
									return
								}
								prev = v
								deliveredRows[r.ID] = true
							}
							lastDelivered[k] = prev
							delete(inFlight, k)
							mu.Unlock()

							if err := s.Delivered(ctx, c, t0); err != nil {
								errCh <- fmt.Errorf("delivered %s: %w", tgt, err)
								return
							}
						}
					}()
				}
			}
			wg.Wait()
			close(errCh)
			var errs []string
			for err := range errCh {
				errs = append(errs, err.Error())
			}
			if len(errs) > 0 {
				t.Fatalf("concurrency errors:\n%s", strings.Join(errs, "\n"))
			}
			if len(deliveredRows) != totalRows {
				t.Fatalf("delivered %d unique rows, want %d", len(deliveredRows), totalRows)
			}
			rows, _, err := s.OutboxPage(ctx, Delivered, Page{Limit: totalRows + 10})
			if err != nil || len(rows) != totalRows {
				t.Fatalf("store delivered count = %d (err %v), want %d", len(rows), err, totalRows)
			}
		})
	}
}

func explainPlan(t *testing.T, s *Store, query string, args ...any) []string {
	t.Helper()
	rows, err := s.db.QueryContext(ctx, "EXPLAIN QUERY PLAN "+query, args...)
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
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return plan
}

func TestClaimAndNextAttemptAtUsePartialIndexes(t *testing.T) {
	t.Parallel()
	s := open(t, tempDB(t))
	const deliveredN = 5000
	const deadN = 500
	const pendingN = 5
	const total = deliveredN + deadN + pendingN + 1 // +1 delivering

	if _, err := s.db.Exec(`
		WITH RECURSIVE seq(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM seq WHERE i < ?)
		INSERT INTO events (id, stream, subject, kind, summary, transition, created_at)
		SELECT i, 's' || (i % 10), 'sub', 'substantive', 'v' || i, '{"kind":"substantive","state":{}}', i FROM seq`, total); err != nil {
		t.Fatal(err)
	}
	if _, err := s.db.Exec(`
		INSERT INTO outbox (event_id, stream, target, status, next_attempt_at, created_at, delivered_at)
		SELECT id, stream, 'bot',
			CASE
				WHEN id <= ? THEN 'delivered'
				WHEN id <= ? THEN 'dead'
				WHEN id = ? THEN 'delivering'
				ELSE 'pending'
			END,
			id, id,
			CASE WHEN id <= ? THEN id ELSE 0 END
		FROM events`, deliveredN, deliveredN+deadN, total, deliveredN); err != nil {
		t.Fatal(err)
	}

	checkPlans := func(phase string) {
		t.Helper()
		for _, tc := range []struct {
			name       string
			query      string
			args       []any
			forbidSort bool
		}{
			{
				name:       "Claim",
				query:      claimQuery,
				args:       []any{"bot", int64(total + 100)},
				forbidSort: true,
			},
			{
				name:  "NextAttemptAt",
				query: nextAttemptQuery,
				args:  []any{"bot"},
			},
		} {
			plan := explainPlan(t, s, tc.query, tc.args...)
			joined := strings.Join(plan, "\n")
			if !strings.Contains(joined, "outbox_active_due") {
				t.Fatalf("%s %s plan does not use outbox_active_due:\n%s", phase, tc.name, joined)
			}
			if !strings.Contains(joined, "outbox_active_group") {
				t.Fatalf("%s %s plan does not use outbox_active_group:\n%s", phase, tc.name, joined)
			}
			for _, line := range plan {
				if strings.HasPrefix(line, "SCAN ") && !strings.Contains(line, "INDEX ") {
					t.Fatalf("%s %s plan does full table scan (%q):\n%s", phase, tc.name, line, joined)
				}
				if tc.forbidSort && strings.Contains(line, "TEMP B-TREE") {
					t.Fatalf("%s %s plan uses temp B-tree (%q):\n%s", phase, tc.name, line, joined)
				}
			}
		}
	}

	checkPlans("before ANALYZE")
	if _, err := s.db.Exec(`ANALYZE`); err != nil {
		t.Fatal(err)
	}
	checkPlans("after ANALYZE")

	// Sanity-check that Claim and NextAttemptAt still return the earliest claimable pending row.
	at, ok, err := s.NextAttemptAt(ctx, "bot")
	if err != nil || !ok || ms(at) != deliveredN+deadN+1 {
		t.Fatalf("NextAttemptAt = %v (ms=%d, ok=%v, err=%v), want ms=%d", at, ms(at), ok, err, deliveredN+deadN+1)
	}
	c, err := s.Claim(ctx, "bot", fromMS(total+100), false)
	if err != nil || c == nil || len(c.Rows) != 1 || c.Rows[0].ID != deliveredN+deadN+1 {
		t.Fatalf("Claim = %+v (err %v), want row %d", c, err, deliveredN+deadN+1)
	}

	// Verify Outbox(status) and Counts use outbox_status instead of scanning all rows.
	statusPlan := strings.Join(explainPlan(t, s, `SELECT `+outboxColumns+` FROM outbox o JOIN events e ON e.id = o.event_id WHERE o.status = ? ORDER BY o.id DESC LIMIT ?`, Dead, 50), "\n")
	if !strings.Contains(statusPlan, "outbox_status") {
		t.Fatalf("Outbox(status) plan does not use outbox_status:\n%s", statusPlan)
	}
	healthPlan := explainPlan(t, s, deliveryHealthQuery)
	for _, line := range healthPlan {
		if strings.HasPrefix(line, "SCAN outbox") && !strings.Contains(line, "outbox_active_group") {
			t.Fatalf("delivery health scans settled rows:\n%s", strings.Join(healthPlan, "\n"))
		}
	}
	countsPlan := strings.Join(explainPlan(t, s, `SELECT status, COUNT(*) FROM outbox GROUP BY status`), "\n")
	if !strings.Contains(countsPlan, "outbox_status") {
		t.Fatalf("Counts(outbox) plan does not use outbox_status:\n%s", countsPlan)
	}
}

// Reproduces the stale sqlite_stat1 poison scenario: ANALYZE / PRAGMA optimize
// runs while outbox has only 1 active row (recording "1 1 1 1 1" for
// outbox_active_group), then thousands of delivered rows accumulate without
// re-analyzing. Pinned INDEXED BY plans must keep Claim and NextAttemptAt on
// outbox_active_due and outbox_active_group with zero full table scans.
func TestClaimAndNextAttemptAtResistStaleAnalyzeStats(t *testing.T) {
	t.Parallel()
	s := open(t, tempDB(t))

	// Seed a single active pending row of one (stream, target) and poison sqlite_stat1.
	enqueue(t, s, "s0", 1, t0)
	if _, err := s.Claim(ctx, "bot", t0.Add(-time.Second), false); err != nil {
		t.Fatal(err)
	}
	if err := s.Optimize(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := s.db.Exec(`ANALYZE`); err != nil {
		t.Fatal(err)
	}
	var stat string
	if err := s.db.QueryRow(`SELECT stat FROM sqlite_stat1 WHERE tbl = 'outbox' AND idx = 'outbox_active_group'`).Scan(&stat); err != nil {
		t.Fatalf("expected sqlite_stat1 entry for outbox_active_group: %v", err)
	}
	if stat != "1 1 1 1 1" {
		t.Fatalf("outbox_active_group stat = %q, want %q", stat, "1 1 1 1 1")
	}

	// Accumulate thousands of historical delivered rows without re-running ANALYZE.
	const deliveredN = 10000
	if _, err := s.db.Exec(`
		WITH RECURSIVE seq(i) AS (SELECT 2 UNION ALL SELECT i + 1 FROM seq WHERE i <= ?)
		INSERT INTO events (id, stream, subject, kind, summary, transition, created_at)
		SELECT i, 's' || (i % 10), 'sub', 'substantive', 'v' || i, '{"kind":"substantive","state":{}}', i FROM seq`, deliveredN+1); err != nil {
		t.Fatal(err)
	}
	if _, err := s.db.Exec(`
		INSERT INTO outbox (event_id, stream, target, status, next_attempt_at, created_at, delivered_at)
		SELECT id, stream, 'bot', 'delivered', id, id, id FROM events WHERE id > 1`); err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		name       string
		query      string
		args       []any
		forbidSort bool
	}{
		{name: "Claim", query: claimQuery, args: []any{"bot", ms(t0) + 1000}, forbidSort: true},
		{name: "NextAttemptAt", query: nextAttemptQuery, args: []any{"bot"}},
	} {
		plan := explainPlan(t, s, tc.query, tc.args...)
		joined := strings.Join(plan, "\n")
		if !strings.Contains(joined, "outbox_active_due") || !strings.Contains(joined, "outbox_active_group") {
			t.Fatalf("%s plan under stale stats dropped partial indexes:\n%s", tc.name, joined)
		}
		for _, line := range plan {
			if strings.HasPrefix(line, "SCAN ") && !strings.Contains(line, "INDEX ") {
				t.Fatalf("%s plan under stale stats fell back to full table scan (%q):\n%s", tc.name, line, joined)
			}
			if tc.forbidSort && strings.Contains(line, "TEMP B-TREE") {
				t.Fatalf("%s plan under stale stats used temp B-tree (%q):\n%s", tc.name, line, joined)
			}
		}
	}

	at, ok, err := s.NextAttemptAt(ctx, "bot")
	if err != nil || !ok || !at.Equal(t0) {
		t.Fatalf("NextAttemptAt = %v (ok=%v, err=%v), want %v", at, ok, err, t0)
	}
	c, err := s.Claim(ctx, "bot", t0, false)
	if err != nil || c == nil || len(c.Rows) != 1 || c.Stream != "s0" {
		t.Fatalf("Claim = %+v (err %v), want s0", c, err)
	}
}

// A wake counts as retrying from its first failure to its last, also while an
// attempt is under way, so that a probe does not see it come and go.
func TestDeliveryHealth(t *testing.T) {
	t.Parallel()
	s := open(t, tempDB(t))
	now := t0
	s.SetNow(func() time.Time { return now })
	want := func(when string, want DeliveryHealth) {
		t.Helper()
		c, err := s.Counts(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if c.Delivery != want {
			t.Fatalf("%s: delivery health = %+v, want %+v", when, c.Delivery, want)
		}
	}
	claim := func() *Claim {
		t.Helper()
		c, err := s.Claim(ctx, "bot", now, false)
		if err != nil || c == nil {
			t.Fatalf("claim = %+v, %v", c, err)
		}
		return c
	}
	fail := func(c *Claim, maxAttempts int) {
		t.Helper()
		if err := s.Failed(ctx, c, now.Add(5*time.Minute), maxAttempts, time.Time{}, "down"); err != nil {
			t.Fatal(err)
		}
	}
	want("empty", DeliveryHealth{})
	enqueue(t, s, "a", 1, t0)
	want("queued", DeliveryHealth{})
	c := claim()
	want("first attempt", DeliveryHealth{})
	fail(c, 300)
	want("failed once", DeliveryHealth{Retrying: 1, OldestRetryingAt: t0, MaxRetryingAttempts: 1})
	now = t0.Add(time.Hour)
	enqueue(t, s, "b", 1, now)
	c = claim()
	want("second attempt", DeliveryHealth{Retrying: 1, OldestRetryingAt: t0, MaxRetryingAttempts: 2})
	fail(c, 2)
	want("dead", DeliveryHealth{LastDeadAt: now})

	dead, _, err := s.OutboxPage(ctx, Dead, Page{Limit: 1})
	if err != nil || len(dead) != 1 {
		t.Fatalf("dead rows = %+v, %v", dead, err)
	}
	if err := s.Retry(ctx, dead[0].ID, t0); err != nil { // Due before b.
		t.Fatal(err)
	}
	want("dead one retried by hand", DeliveryHealth{})
	c = claim()
	want("its first attempt", DeliveryHealth{})
	fail(c, 300)
	want("failed again", DeliveryHealth{Retrying: 1, OldestRetryingAt: t0, MaxRetryingAttempts: 1})
	if err := s.Retry(ctx, dead[0].ID, t0); err != nil {
		t.Fatal(err)
	}
	want("retrying one retried by hand", DeliveryHealth{})
	fail(claim(), 1)
	want("dead again", DeliveryHealth{LastDeadAt: now})

	c = claim()
	fail(c, 300)
	want("another failed", DeliveryHealth{Retrying: 1, OldestRetryingAt: now, MaxRetryingAttempts: 1, LastDeadAt: now})
	died := now
	now = now.Add(time.Hour)
	if err := s.Delivered(ctx, claim(), now); err != nil {
		t.Fatal(err)
	}
	want("delivered", DeliveryHealth{LastDeadAt: died})
}

func sole(Watch) bool { return true }

// claimWake adds an active watch of the given origin and claims its first wake.
func claimWake(t *testing.T, s *Store, id, origin string) *Claim {
	t.Helper()
	insert(t, s, Watch{ID: id, Subject: id, Spec: json.RawMessage(`{}`), Origin: origin, Interval: time.Minute, NextPollAt: t0, CreatedAt: t0})
	wake(t, s, id, "open")
	c, err := s.Claim(ctx, "bot", t0, true)
	if err != nil || c == nil || len(c.Rows) != 1 || c.Rows[0].WatchID != id {
		t.Fatalf("claim = %+v, %v; want the wake of %s", c, err, id)
	}
	return c
}

var untilMerged = mustCompilePolicy(transition.PolicyConfig{EmitInitial: true, AutoComplete: transition.Match{"state": {In: []string{"merged"}}}})

// wake commits a poll of watch id. The state "merged" completes it.
func wake(t *testing.T, s *Store, id, state string) {
	t.Helper()
	if _, err := s.Apply(ctx, t0, Batch{Poll: id, Updates: []Update{{
		Stream: WatchStream(id), Subject: id, WatchID: id, Targets: []string{"bot"},
		Eval: func(prev transition.Snapshot) (transition.Snapshot, *transition.Transition, error) {
			return transition.Evaluate(prev, transition.Observation{"state": state}, untilMerged, t0)
		},
	}}}); err != nil {
		t.Error(err)
	}
}

func TestDrop(t *testing.T) {
	t.Parallel()
	exec := func(query string) func(*testing.T, *Store) {
		return func(t *testing.T, s *Store) {
			if _, err := s.db.Exec(query); err != nil {
				t.Fatal(err)
			}
		}
	}
	unwatch := func(t *testing.T, s *Store) {
		if err := s.DeleteWatch(ctx, "w"); err != nil {
			t.Fatal(err)
		}
	}
	for name, tc := range map[string]struct {
		origin  string
		before  func(*testing.T, *Store) // after the claim
		shared  bool                     // the watch wakes another target too
		dropped bool
		status  string // of the watch afterwards, or "" if it is gone
	}{
		"active":                      {origin: OriginAPI, dropped: true},
		"completed":                   {origin: OriginAPI, before: func(t *testing.T, s *Store) { wake(t, s, "w", "merged") }, dropped: true, status: Completed},
		"expired":                     {origin: OriginAPI, before: exec(`UPDATE watches SET status = 'expired'`), dropped: true, status: Expired},
		"unwatched":                   {origin: OriginAPI, before: unwatch, dropped: true},
		"wakes another target too":    {origin: OriginAPI, shared: true, status: Active},
		"declared by the config":      {origin: OriginConfig, status: Active},
		"no longer in the config":     {origin: OriginConfig, before: unwatch},
		"gone, and of unknown origin": {before: unwatch},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			s := open(t, tempDB(t))
			c := claimWake(t, s, "w", tc.origin)
			if tc.before != nil {
				tc.before(t, s)
			}
			now := t0.Add(time.Hour)
			s.SetNow(func() time.Time { return now })
			ok, deleted, err := s.Drop(ctx, c, func(Watch) bool { return !tc.shared }, "gone")
			if err != nil || ok != tc.dropped || (deleted != nil) != (name == "active") {
				t.Fatalf("Drop = %v, %+v, %v; want %v", ok, deleted, err, tc.dropped)
			}
			w, err := s.Watch(ctx, "w")
			if w.Status != tc.status || (tc.status == "") != errors.Is(err, ErrNotFound) {
				t.Errorf("watch = %+v, %v; want status %q", w, err, tc.status)
			}
			var snapshots int
			if err := s.db.QueryRow(`SELECT COUNT(*) FROM snapshots`).Scan(&snapshots); err != nil || (snapshots == 0) != (tc.status == "") {
				t.Errorf("%d snapshots, %v, of a watch with status %q", snapshots, err, tc.status)
			}
			rows, _, err := s.OutboxPage(ctx, "", Page{})
			if err != nil {
				t.Fatal(err)
			}
			r := rows[len(rows)-1]
			if !tc.dropped {
				if r.Status != Delivering || r.LastError != "" {
					t.Errorf("row = %+v, want it left to the claim", r)
				}
				return
			}
			if r.Status != Dropped || r.LastError != "gone" || r.Attempts != 1 || !r.NextAttemptAt.Equal(now) {
				t.Errorf("row = %+v, want it dropped at %v", r, now)
			}
			if n, err := s.Counts(ctx); err != nil || n.Outbox[Dropped] != 1 || n.Outbox[Dead] != 0 || n.Delivery != (DeliveryHealth{}) {
				t.Errorf("counts = %+v, %v; want one dropped and nothing for a probe", n, err)
			}
			if err := s.Retry(ctx, r.ID, now); err != nil {
				t.Fatal(err)
			}
			if rows, _, err = s.OutboxPage(ctx, Pending, Page{}); err != nil || !slices.ContainsFunc(rows, func(p OutboxRow) bool { return p.ID == r.ID && p.Attempts == 0 && p.LastError == "" }) {
				t.Errorf("pending after a retry by hand = %+v, %v", rows, err)
			}
		})
	}
}

// A drop that fails halfway leaves both the watch and the claim as they were.
func TestDropIsAtomic(t *testing.T) {
	t.Parallel()
	for name, trigger := range map[string]string{
		"row":      `BEFORE UPDATE OF status ON outbox WHEN NEW.status = 'dropped'`,
		"watch":    `BEFORE DELETE ON watches`,
		"snapshot": `BEFORE DELETE ON snapshots`,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			s := open(t, tempDB(t))
			c := claimWake(t, s, "w", OriginAPI)
			if _, err := s.db.Exec(`CREATE TRIGGER refuse ` + trigger + ` BEGIN SELECT RAISE(ABORT, 'database or disk is full'); END`); err != nil {
				t.Fatal(err)
			}
			if ok, deleted, err := s.Drop(ctx, c, sole, "gone"); err == nil || ok || deleted != nil {
				t.Fatalf("Drop = %v, %+v, %v; want only an error", ok, deleted, err)
			}
			if w, err := s.Watch(ctx, "w"); err != nil || w.Status != Active {
				t.Errorf("watch = %+v, %v; want it active", w, err)
			}
			if rows, _, err := s.OutboxPage(ctx, Delivering, Page{}); err != nil || len(rows) != 1 {
				t.Errorf("delivering = %+v, %v; want the claimed row", rows, err)
			}
			if _, err := s.db.Exec(`DROP TRIGGER refuse`); err != nil {
				t.Fatal(err)
			}
			if ok, deleted, err := s.Drop(ctx, c, sole, "gone"); err != nil || !ok || deleted == nil {
				t.Fatalf("Drop again = %v, %+v, %v", ok, deleted, err)
			}
		})
	}
}

// Whatever lands first of a drop, the poll that completes the watch and an
// unwatch, the wake is dropped and the watch does not stay active.
func TestDropRacesAPollAndAnUnwatch(t *testing.T) {
	t.Parallel()
	s := open(t, tempDB(t))
	for i := range 50 {
		id := fmt.Sprint("w", i)
		c := claimWake(t, s, id, OriginAPI)
		var wg sync.WaitGroup
		wg.Go(func() { wake(t, s, id, "merged") })
		if i%2 == 0 {
			wg.Go(func() {
				if err := s.DeleteWatch(ctx, id); err != nil && !errors.Is(err, ErrNotFound) {
					t.Error(err)
				}
			})
		}
		wg.Go(func() {
			if ok, _, err := s.Drop(ctx, c, sole, "gone"); !ok || err != nil {
				t.Errorf("Drop = %v, %v", ok, err)
			}
		})
		wg.Wait()
		if w, err := s.Watch(ctx, id); err == nil && w.Status != Completed || err != nil && !errors.Is(err, ErrNotFound) {
			t.Errorf("watch = %+v, %v; want it completed or gone", w, err)
		}
		// The wake of a completion that came first is still to be tried.
		next, err := s.Claim(ctx, "bot", t0, true)
		if err != nil {
			t.Fatal(err)
		}
		if next != nil {
			if ok, _, err := s.Drop(ctx, next, sole, "gone"); !ok || err != nil {
				t.Errorf("Drop of the last wake = %v, %v", ok, err)
			}
		}
	}
	rows, _, err := s.OutboxPage(ctx, "", Page{})
	if err != nil || len(rows) < 50 || slices.ContainsFunc(rows, func(r OutboxRow) bool { return r.Status != Dropped }) {
		t.Errorf("%d rows, %v, want all dropped: %+v", len(rows), err, rows)
	}
}
