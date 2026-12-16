package outbox

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/chhoumann/rouse/internal/store"
	"github.com/chhoumann/rouse/internal/target"
	"github.com/chhoumann/rouse/internal/transition"
)

var ctx = context.Background()

type recorder struct {
	mu   sync.Mutex
	up   bool
	got  []target.Envelope
	srv  *httptest.Server
	hits int
}

func newRecorder(t *testing.T) *recorder {
	r := &recorder{}
	r.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		r.mu.Lock()
		defer r.mu.Unlock()
		r.hits++
		if !r.up {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		var env target.Envelope
		body, _ := io.ReadAll(req.Body)
		json.Unmarshal(body, &env)
		r.got = append(r.got, env)
	}))
	t.Cleanup(r.srv.Close)
	return r
}

type rig struct {
	t   *testing.T
	s   *store.Store
	rec *recorder
	w   *Worker
	now time.Time
}

func newRig(t *testing.T, backoffBase time.Duration) *rig {
	s, err := store.Open(filepath.Join(t.TempDir(), "rouse.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	r := &rig{t: t, s: s, rec: newRecorder(t), now: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
	bot, _ := target.New("bot", target.Config{Type: "webhook", URL: r.rec.srv.URL, Coalesce: true})
	r.w = &Worker{
		Store: s, Targets: map[string]*target.Target{"bot": bot}, Now: func() time.Time { return r.now },
		BackoffBase: backoffBase, BackoffMax: time.Hour, Log: slog.New(slog.DiscardHandler),
	}
	return r
}

func (r *rig) enqueue(status string) {
	_, err := r.s.Apply(ctx, r.now, store.Batch{Updates: []store.Update{{
		Stream: store.RouteStream("alerts", "cpu"), Subject: "cpu", Route: "alerts", Targets: []string{"bot"},
		Eval: func(prev transition.Snapshot) (transition.Snapshot, *transition.Transition, error) {
			return transition.Evaluate(prev, transition.Observation{"status": status}, transition.Policy{EmitInitial: true}, r.now)
		},
	}}})
	if err != nil {
		r.t.Fatal(err)
	}
}

// A new wake joining a coalesced backlog must not reset the backlog's
// backoff to its first step.
func TestCoalescedRetryKeepsTheBacklogsBackoff(t *testing.T) {
	r := newRig(t, time.Minute)
	r.enqueue("firing")
	for range 4 {
		r.w.DeliverOne(ctx)
		next, _, _ := r.s.NextAttemptAt(ctx)
		r.now = next
	}
	r.enqueue("resolved")
	r.w.DeliverOne(ctx)
	next, _, _ := r.s.NextAttemptAt(ctx)
	if wait := next.Sub(r.now); wait < 8*time.Minute {
		t.Fatalf("after the 5th failure the backlog waits %s, want at least half of 16m: a new row reset the backoff", wait)
	}
}

func TestWorkerRetriesThenCoalescesBacklog(t *testing.T) {
	r := newRig(t, time.Second)
	s, rec, w, enqueue := r.s, r.rec, r.w, r.enqueue

	enqueue("firing")
	if ok, err := w.DeliverOne(ctx); !ok || err != nil {
		t.Fatalf("first attempt: claimed=%v err=%v", ok, err)
	}
	enqueue("resolved")
	enqueue("firing")
	if ok, _ := w.DeliverOne(ctx); ok {
		t.Fatal("delivered during backoff")
	}

	rec.mu.Lock()
	rec.up = true
	rec.mu.Unlock()
	r.now = r.now.Add(time.Second)
	if ok, err := w.DeliverOne(ctx); !ok || err != nil {
		t.Fatalf("after recovery: claimed=%v err=%v", ok, err)
	}
	if ok, _ := w.DeliverOne(ctx); ok {
		t.Fatal("a second delivery followed the coalesced one")
	}
	if len(rec.got) != 1 {
		t.Fatalf("target got %d deliveries, want 1", len(rec.got))
	}
	env := rec.got[0]
	if env.Count != 3 || len(env.Coalesced) != 2 || env.State["status"] != "firing" || env.Summary != "cpu: status resolved -> firing (+2 earlier)" {
		t.Fatalf("envelope = %+v", env)
	}
	if rows, _ := s.Outbox(ctx, store.Delivered, 10); len(rows) != 3 {
		t.Fatalf("%d rows marked delivered, want 3", len(rows))
	}
}

func TestBackoffIsCappedWithJitter(t *testing.T) {
	w := &Worker{BackoffBase: time.Second, BackoffMax: time.Minute}
	for attempt, want := range map[int]time.Duration{1: time.Second, 3: 4 * time.Second, 10: time.Minute, 500: time.Minute} {
		for range 50 {
			if d := w.backoff(attempt); d < want/2 || d > want {
				t.Fatalf("backoff(%d) = %s, want within [%s, %s]", attempt, d, want/2, want)
			}
		}
	}
	long := &Worker{BackoffBase: 10 * time.Second, BackoffMax: time.Hour}
	if d := long.backoff(31); d < 30*time.Minute || d > time.Hour {
		t.Fatalf("backoff(31) with a 10s base = %s, want within [30m, 1h]", d)
	}
}

func TestUnknownTargetGoesDead(t *testing.T) {
	s, _ := store.Open(filepath.Join(t.TempDir(), "rouse.db"))
	defer s.Close()
	now := time.Now()
	s.Apply(ctx, now, store.Batch{Updates: []store.Update{{
		Stream: "x", Subject: "x", Targets: []string{"gone"},
		Eval: func(prev transition.Snapshot) (transition.Snapshot, *transition.Transition, error) {
			return transition.Evaluate(prev, transition.Observation{"v": 1}, transition.Policy{EmitInitial: true}, now)
		},
	}}})
	w := &Worker{Store: s, Targets: map[string]*target.Target{}, Now: time.Now, BackoffBase: time.Second, BackoffMax: time.Minute, Log: slog.New(slog.DiscardHandler)}
	w.DeliverOne(ctx)
	if dead, _ := s.Outbox(ctx, store.Dead, 10); len(dead) != 1 {
		t.Fatal("a wake for an unconfigured target did not go dead")
	}
}

func TestDeliverOneReleasesClaimOnCancel(t *testing.T) {
	started, release := make(chan struct{}), make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(started)
		<-release
	}))
	defer srv.Close()
	defer close(release)

	s, err := store.Open(filepath.Join(t.TempDir(), "rouse.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	if _, err := s.Apply(ctx, now, store.Batch{Updates: []store.Update{{
		Stream: "x", Subject: "x", Targets: []string{"slow"},
		Eval: func(prev transition.Snapshot) (transition.Snapshot, *transition.Transition, error) {
			return transition.Evaluate(prev, transition.Observation{"v": 1}, transition.Policy{EmitInitial: true}, now)
		},
	}}}); err != nil {
		t.Fatal(err)
	}
	slow, err := target.New("slow", target.Config{Type: "webhook", URL: srv.URL, MaxAttempts: 1})
	if err != nil {
		t.Fatal(err)
	}
	w := &Worker{
		Store: s, Targets: map[string]*target.Target{"slow": slow},
		Now: func() time.Time { return now }, BackoffBase: time.Second, BackoffMax: time.Minute,
		Log: slog.New(slog.DiscardHandler),
	}

	cctx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() {
		_, err := w.DeliverOne(cctx)
		done <- err
	}()
	<-started
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("DeliverOne after cancel: %v", err)
	}

	pending, err := s.Outbox(ctx, store.Pending, 10)
	if err != nil || len(pending) != 1 {
		t.Fatalf("pending rows = %+v (err %v), want 1", pending, err)
	}
	if pending[0].Attempts != 0 || pending[0].LastError != "" {
		t.Fatalf("released row = %+v, want attempts=0 and empty last_error", pending[0])
	}
	claim, err := s.Claim(ctx, now, time.Minute, func(string) bool { return false })
	if err != nil || claim == nil {
		t.Fatalf("released row not immediately claimable at now: claim=%+v err=%v", claim, err)
	}
}

func TestZeroValueWorkerIsSafe(t *testing.T) {
	rec := newRecorder(t)
	rec.up = true
	bot, err := target.New("bot", target.Config{Type: "webhook", URL: rec.srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	s, err := store.Open(filepath.Join(t.TempDir(), "rouse.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	now := time.Now()
	if _, err := s.Apply(ctx, now, store.Batch{Updates: []store.Update{{
		Stream: "x", Subject: "x", Targets: []string{"bot"},
		Eval: func(prev transition.Snapshot) (transition.Snapshot, *transition.Transition, error) {
			return transition.Evaluate(prev, transition.Observation{"v": 1}, transition.Policy{EmitInitial: true}, now)
		},
	}}}); err != nil {
		t.Fatal(err)
	}

	w := &Worker{Store: s, Targets: map[string]*target.Target{"bot": bot}}
	if d := w.backoff(1); d <= 0 {
		t.Fatalf("zero-value worker backoff = %s, want > 0", d)
	}
	if ok, err := w.DeliverOne(ctx); !ok || err != nil {
		t.Fatalf("zero-value worker DeliverOne: ok=%v err=%v", ok, err)
	}
}
