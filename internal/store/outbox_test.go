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
		Eval: func(prev transition.Snapshot) (transition.Snapshot, []transition.Transition) {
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
	s.Close() // crash mid-delivery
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

// A completion from a worker whose lease was taken over must not clobber the
// new owner's claim.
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

// TestOutboxSurvivesCrashes runs random interleavings of enqueues, deliveries,
// failures, crashes (closing the database mid-delivery) and clock jumps, then
// drains the queue and checks that
//   - every event is delivered (alone or coalesced): nothing is lost;
//   - a row marked delivered is never handed out again;
//   - each delivery's last row is the newest event of its stream at claim time.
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

			newest := map[string]int64{} // stream -> newest event id
			var events []int64
			delivered := map[int64]bool{} // event ids delivered
			doneRows := map[int64]bool{}  // outbox row ids marked delivered
			value := 0

			enq := func() {
				stream := []string{"a", "b"}[rng.IntN(2)]
				value++
				enqueue(t, s, stream, value, now)
				evs, _ := s.Events(ctx, stream, 1)
				newest[stream] = evs[0].ID
				events = append(events, evs[0].ID)
			}
			deliver := func(outcome int) {
				c, err := s.Claim(ctx, now, lease, policy)
				if err != nil {
					t.Fatal(err)
				}
				if c == nil {
					return
				}
				for _, r := range c.Rows {
					if doneRows[r.ID] {
						t.Fatalf("row %d handed out again after delivery", r.ID)
					}
				}
				last := c.Rows[len(c.Rows)-1]
				if coalesce && last.EventID != newest[last.Stream] {
					t.Fatalf("coalesced delivery ends at event %d, newest is %d", last.EventID, newest[last.Stream])
				}
				switch outcome {
				case 0: // delivered
					if err := s.Delivered(ctx, c, now); err != nil {
						t.Fatal(err)
					}
					for _, r := range c.Rows {
						doneRows[r.ID] = true
						delivered[r.EventID] = true
					}
				case 1: // target down
					if err := s.Failed(ctx, c, now.Add(time.Duration(rng.IntN(3))*time.Second), 1000, "down"); err != nil {
						t.Fatal(err)
					}
				default: // crash before the outcome is recorded
					s.Close()
					s = open(t, path)
				}
			}

			for range 150 {
				switch rng.IntN(5) {
				case 0, 1:
					enq()
				case 2:
					deliver(rng.IntN(3))
				case 3:
					deliver(0)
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
				deliver(0)
			}
			for _, id := range events {
				if !delivered[id] {
					t.Fatalf("event %d was never delivered", id)
				}
			}
		})
	}
}

func TestOutboxRowCarriesEventData(t *testing.T) {
	s := open(t, tempDB(t))
	u := observe("watch:w1", transition.Observation{"v": 1}, "bot")
	u.Subject, u.WatchID, u.Args = "acme/app#1", "", map[string]string{"session": "s1"}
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
