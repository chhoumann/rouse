package store

import (
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"
	"time"

	"github.com/chhoumann/rouse/internal/transition"
)

func always(string) bool { return true }
func never(string) bool  { return false }

func enqueue(t *testing.T, s *Store, stream string, v int, at time.Time) {
	t.Helper()
	if _, err := s.Apply(ctx, at, Batch{Updates: []Update{{
		Stream: stream, Subject: stream, Targets: []string{"bot"},
		Eval: func(prev transition.Snapshot) (transition.Snapshot, *transition.Transition, error) {
			return transition.Evaluate(prev, transition.Observation{"v": v}, statusPolicy, at)
		},
	}}}); err != nil {
		t.Fatal(err)
	}
}

func stateV(t *testing.T, r OutboxRow) string {
	t.Helper()
	var tr transition.Transition
	if err := transition.Decode(r.Transition, &tr); err != nil {
		t.Fatal(err)
	}
	return transition.String(tr.State["v"])
}

func TestClaimIsFIFOPerStream(t *testing.T) {
	s := open(t, tempDB(t))
	enqueue(t, s, "a", 1, t0)
	enqueue(t, s, "a", 2, t0)
	enqueue(t, s, "b", 1, t0)

	c1, _ := s.Claim(ctx, t0, time.Minute, never)
	c2, _ := s.Claim(ctx, t0, time.Minute, never)
	if c1 == nil || c2 == nil || c1.Rows[0].Stream != "a" || c2.Rows[0].Stream != "b" {
		t.Fatalf("claims = %+v, %+v; want a's first row, then b (a's second waits)", c1, c2)
	}
	if c3, _ := s.Claim(ctx, t0, time.Minute, never); c3 != nil {
		t.Fatal("claimed a's second row while its first was in flight")
	}
	if err := s.Delivered(ctx, c1, t0); err != nil {
		t.Fatal(err)
	}
	c3, _ := s.Claim(ctx, t0, time.Minute, never)
	if c3 == nil || stateV(t, c3.Rows[0]) != "2" {
		t.Fatal("a's second row did not follow its first")
	}
}

func TestClaimCoalescesBacklog(t *testing.T) {
	s := open(t, tempDB(t))
	for v := 1; v <= 3; v++ {
		enqueue(t, s, "a", v, t0)
	}
	c, _ := s.Claim(ctx, t0, time.Minute, always)
	if c == nil || len(c.Rows) != 3 || stateV(t, c.Rows[2]) != "3" {
		t.Fatalf("coalesced claim = %+v, want 3 rows ending at v=3", c)
	}
	if err := s.Delivered(ctx, c, t0); err != nil {
		t.Fatal(err)
	}
	if rows, _ := s.Outbox(ctx, Delivered, 10); len(rows) != 3 {
		t.Fatalf("%d rows delivered, want 3", len(rows))
	}
}

func TestLeaseRecoveryAndDeadLetter(t *testing.T) {
	path := tempDB(t)
	s := open(t, path)
	enqueue(t, s, "a", 1, t0)
	if c, _ := s.Claim(ctx, t0, time.Minute, never); c == nil {
		t.Fatal("nothing claimed")
	}
	s.Close()
	s = open(t, path)
	if c, _ := s.Claim(ctx, t0.Add(30*time.Second), time.Minute, never); c != nil {
		t.Fatal("reclaimed a row before its lease expired")
	}
	c, _ := s.Claim(ctx, t0.Add(time.Minute), time.Minute, never)
	if c == nil || c.Rows[0].Attempts != 2 {
		t.Fatalf("after lease expiry: %+v, want the row on attempt 2", c)
	}
	if err := s.Failed(ctx, c, t0.Add(2*time.Minute), 2, "boom"); err != nil {
		t.Fatal(err)
	}
	dead, _ := s.Outbox(ctx, Dead, 10)
	if len(dead) != 1 || dead[0].LastError != "boom" {
		t.Fatalf("dead rows = %+v", dead)
	}
	if err := s.Retry(ctx, dead[0].ID, t0); err != nil {
		t.Fatal(err)
	}
	if c, _ := s.Claim(ctx, t0.Add(2*time.Minute), time.Minute, never); c == nil || c.Rows[0].Attempts != 1 {
		t.Fatal("retried row was not claimable with a fresh budget")
	}
}

func TestStaleLeaseCannotComplete(t *testing.T) {
	s := open(t, tempDB(t))
	enqueue(t, s, "a", 1, t0)
	stale, _ := s.Claim(ctx, t0, time.Minute, never)
	fresh, _ := s.Claim(ctx, t0.Add(time.Minute), time.Minute, never)
	if fresh == nil {
		t.Fatal("expired lease was not reclaimed")
	}
	if err := s.Failed(ctx, stale, t0.Add(time.Hour), 1, "stale"); err != nil {
		t.Fatal(err)
	}
	if rows, _ := s.Outbox(ctx, Delivering, 10); len(rows) != 1 {
		t.Fatal("stale failure overwrote the live lease")
	}
}

type outcome int

const (
	outcomeDelivered outcome = iota
	outcomeFailed
	outcomeCrash
)

func TestOutboxSurvivesCrashes(t *testing.T) {
	const lease = time.Minute
	for seed := range uint64(30) {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			rng := rand.New(rand.NewPCG(seed, 7))
			path := tempDB(t)
			s := open(t, path)
			now := t0
			coalesce := rng.IntN(2) == 0
			policy := func(string) bool { return coalesce }

			newestEventByStream := map[string]int64{}
			var events []int64
			deliveredEventIDs := map[int64]bool{}
			deliveredRowIDs := map[int64]bool{}
			value := 0

			enq := func() {
				stream := []string{"a", "b"}[rng.IntN(2)]
				value++
				enqueue(t, s, stream, value, now)
				evs, _ := s.Events(ctx, stream, 1)
				newestEventByStream[stream] = evs[0].ID
				events = append(events, evs[0].ID)
			}
			deliver := func(o outcome) {
				c, err := s.Claim(ctx, now, lease, policy)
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
				if coalesce && last.EventID != newestEventByStream[last.Stream] {
					t.Fatalf("coalesced delivery ends at event %d, newest is %d", last.EventID, newestEventByStream[last.Stream])
				}
				switch o {
				case outcomeDelivered:
					if err := s.Delivered(ctx, c, now); err != nil {
						t.Fatal(err)
					}
					for _, r := range c.Rows {
						deliveredRowIDs[r.ID] = true
						deliveredEventIDs[r.EventID] = true
					}
				case outcomeFailed:
					if err := s.Failed(ctx, c, now.Add(time.Duration(rng.IntN(3))*time.Second), 1000, "down"); err != nil {
						t.Fatal(err)
					}
				case outcomeCrash:
					s.Close()
					s = open(t, path)
				}
			}

			for range 150 {
				switch rng.IntN(5) {
				case 0, 1:
					enq()
				case 2:
					deliver(outcome(rng.IntN(3)))
				case 3:
					deliver(outcomeDelivered)
				default:
					now = now.Add(time.Duration(rng.IntN(90)) * time.Second)
				}
			}
			undelivered := func() bool {
				rows, _ := s.Outbox(ctx, "", 10000)
				return slices.ContainsFunc(rows, func(r OutboxRow) bool { return r.Status != Delivered })
			}
			for i := 0; undelivered(); i++ {
				if i == len(events)+1 {
					t.Fatal("queue did not drain")
				}
				now = now.Add(lease)
				deliver(outcomeDelivered)
			}
			for _, id := range events {
				if !deliveredEventIDs[id] {
					t.Fatalf("event %d was never delivered", id)
				}
			}
		})
	}
}

func TestOutboxRowCarriesEventData(t *testing.T) {
	s := open(t, tempDB(t))
	u := observe("watch:w1", transition.Observation{"v": 1}, "bot")
	u.Subject, u.Args = "acme/app#1", map[string]string{"session": "s1"}
	if _, err := s.Apply(ctx, t0, Batch{Updates: []Update{u}}); err != nil {
		t.Fatal(err)
	}
	c, _ := s.Claim(ctx, t0, time.Minute, never)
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
	s := open(t, tempDB(t))
	enqueue(t, s, "a", 1, t0)
	c, _ := s.Claim(ctx, t0, time.Minute, never)
	retry := t0.Add(5 * time.Minute)
	if err := s.Failed(ctx, c, retry, 10, "down"); err != nil {
		t.Fatal(err)
	}
	enqueue(t, s, "a", 2, t0.Add(time.Second))
	now := t0.Add(2 * time.Second)
	if c, _ := s.Claim(ctx, now, time.Minute, never); c != nil {
		t.Fatal("claimed a row behind a retrying head")
	}
	at, ok, err := s.NextAttemptAt(ctx)
	if err != nil || !ok || !at.Equal(retry) {
		t.Fatalf("next attempt = %v (ok %v, err %v), want the head's retry at %v", at, ok, err, retry)
	}
}

// SQLite caps bound variables (32766 in the pinned driver), so a coalesced
// claim must not bind one per row.
func TestCoalescedClaimHasNoRowLimit(t *testing.T) {
	s := open(t, tempDB(t))
	const n = 33000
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
	c, err := s.Claim(ctx, t0, time.Minute, always)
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
	s := open(t, tempDB(t))
	enqueue(t, s, "a", 1, t0)
	enqueue(t, s, "b", 1, t0)
	// Dead-letter row on stream b so we have both a pending row (stream a)
	// and a dead row (stream b) with empty lease_token.
	c, err := s.Claim(ctx, t0, time.Minute, never)
	if err != nil || c == nil {
		t.Fatalf("claim: %+v %v", c, err)
	}
	if err := s.Failed(ctx, c, t0.Add(time.Minute), 1, "boom"); err != nil {
		t.Fatal(err)
	}

	for _, bad := range []*Claim{nil, {}} {
		if err := s.Delivered(ctx, bad, t0); err == nil {
			t.Errorf("Delivered(%#v) succeeded, want error", bad)
		}
		if err := s.Failed(ctx, bad, t0.Add(time.Minute), 1, "bad"); err == nil {
			t.Errorf("Failed(%#v) succeeded, want error", bad)
		}
		if err := s.Release(ctx, bad, t0); err == nil {
			t.Errorf("Release(%#v) succeeded, want error", bad)
		}
	}

	pending, err := s.Outbox(ctx, Pending, 10)
	if err != nil || len(pending) != 1 || pending[0].LastError != "" {
		t.Fatalf("pending rows mutated by empty claim: %+v (err %v)", pending, err)
	}
	dead, err := s.Outbox(ctx, Dead, 10)
	if err != nil || len(dead) != 1 || dead[0].LastError != "boom" {
		t.Fatalf("dead rows mutated by empty claim: %+v (err %v)", dead, err)
	}
}

func TestRetryBehindLiveLeaseDoesNotStealLease(t *testing.T) {
	for _, coalesce := range []bool{false, true} {
		t.Run(fmt.Sprintf("coalesce=%v", coalesce), func(t *testing.T) {
			s := open(t, tempDB(t))
			enqueue(t, s, "a", 1, t0)
			enqueue(t, s, "a", 2, t0)

			// Dead-letter row 1.
			c1, err := s.Claim(ctx, t0, time.Minute, never)
			if err != nil || c1 == nil || stateV(t, c1.Rows[0]) != "1" {
				t.Fatalf("claim row 1: %+v %v", c1, err)
			}
			row1ID := c1.Rows[0].ID
			if err := s.Failed(ctx, c1, t0.Add(time.Minute), 1, "boom"); err != nil {
				t.Fatal(err)
			}

			// Claim row 2 with a live lease until t0 + 10m.
			leaseEnd := t0.Add(10 * time.Minute)
			c2, err := s.Claim(ctx, t0, 10*time.Minute, never)
			if err != nil || c2 == nil || stateV(t, c2.Rows[0]) != "2" {
				t.Fatalf("claim row 2: %+v %v", c2, err)
			}

			// Retry row 1 while row 2's lease is still live.
			now := t0.Add(time.Minute)
			if err := s.Retry(ctx, row1ID, now); err != nil {
				t.Fatal(err)
			}

			policy := func(string) bool { return coalesce }
			if stolen, err := s.Claim(ctx, now, time.Minute, policy); err != nil || stolen != nil {
				t.Fatalf("Claim stole or bypassed live lease: %+v (err %v)", stolen, err)
			}
			at, ok, err := s.NextAttemptAt(ctx)
			if err != nil || !ok || !at.Equal(leaseEnd) {
				t.Fatalf("NextAttemptAt = %v (ok %v, err %v), want row 2's lease expiry %v", at, ok, err, leaseEnd)
			}

			// Row 2's original delivery still completes cleanly.
			if err := s.Delivered(ctx, c2, now); err != nil {
				t.Fatal(err)
			}
			// Now row 1 is immediately claimable.
			c1Retry, err := s.Claim(ctx, now, time.Minute, policy)
			if err != nil || c1Retry == nil || len(c1Retry.Rows) != 1 || c1Retry.Rows[0].ID != row1ID {
				t.Fatalf("claim row 1 after row 2 delivered: %+v (err %v)", c1Retry, err)
			}
		})
	}
}
