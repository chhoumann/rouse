package outbox

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/chhoumann/rouse/internal/store"
	"github.com/chhoumann/rouse/internal/target"
	"github.com/chhoumann/rouse/internal/trace"
	"github.com/chhoumann/rouse/internal/transition"
)

var (
	ctx               = context.Background()
	emitInitialPolicy = func() transition.Policy {
		p, err := transition.Compile(transition.PolicyConfig{EmitInitial: true})
		if err != nil {
			panic(err)
		}
		return p
	}()
)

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

func (r *recorder) count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.got)
}

type rig struct {
	t   *testing.T
	s   *store.Store
	rec *recorder
	w   *Worker
	now time.Time
}

func newRig(t *testing.T, backoffBase time.Duration) *rig {
	return newRigAt(t, filepath.Join(t.TempDir(), "rouse.db"), backoffBase)
}

func newRigAt(t *testing.T, path string, backoffBase time.Duration) *rig {
	s, err := store.Open(path)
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
			return transition.Evaluate(prev, transition.Observation{"status": status}, emitInitialPolicy, r.now)
		},
	}}})
	if err != nil {
		r.t.Fatal(err)
	}
}

// run starts the worker, and stops it when the test ends if not before.
func run(t *testing.T, w *Worker) (stop func()) {
	rctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() { defer close(done); w.Run(rctx) }()
	stop = func() { cancel(); <-done }
	t.Cleanup(stop)
	return stop
}

// runDue runs the worker until nothing is due for the target, and reports whether
// it tried any wake. The worker's clock must stand still, and the target have no
// concurrency limit.
func runDue(t *testing.T, w *Worker, name string) (tried bool) {
	t.Helper()
	rows := func() []store.OutboxRow {
		rows, _, err := w.Store.OutboxPage(ctx, "", store.Page{})
		if err != nil {
			t.Fatal(err)
		}
		return rows
	}
	// Unbuffered, so the worker takes a wake only after a pass that claimed nothing.
	wake := make(chan struct{})
	w.wakeCh = map[string]chan struct{}{name: wake}
	idle := func() {
		select {
		case wake <- struct{}{}:
		case <-time.After(time.Minute):
			t.Fatal("the worker takes no wake")
		}
	}
	first := rows()
	last := first
	defer run(t, w)()
	within(t, "the worker to go idle", func() bool {
		last = rows()
		idle()
		idle() // A whole pass lies between the two, and a claim in it counts an attempt.
		delivering := func(r store.OutboxRow) bool { return r.Status == store.Delivering }
		return !slices.ContainsFunc(last, delivering) && reflect.DeepEqual(rows(), last)
	})
	return !reflect.DeepEqual(last, first)
}

// A new wake joining a coalesced backlog must not reset the backlog's
// backoff to its first step.
func TestCoalescedRetryKeepsTheBacklogsBackoff(t *testing.T) {
	r := newRig(t, time.Minute)
	r.enqueue("firing")
	for range 4 {
		runDue(t, r.w, "bot")
		next, _, _ := r.s.NextAttemptAt(ctx, "bot")
		r.now = next
	}
	r.enqueue("resolved")
	runDue(t, r.w, "bot")
	next, _, _ := r.s.NextAttemptAt(ctx, "bot")
	if wait := next.Sub(r.now); wait < 8*time.Minute {
		t.Fatalf("after the 5th failure the backlog waits %s, want at least half of 16m: a new row reset the backoff", wait)
	}
}

func TestWorkerRetriesThenCoalescesBacklog(t *testing.T) {
	r := newRig(t, time.Second)
	s, rec, w, enqueue := r.s, r.rec, r.w, r.enqueue

	enqueue("firing")
	if !runDue(t, w, "bot") {
		t.Fatal("no first attempt")
	}
	enqueue("resolved")
	enqueue("firing")
	if runDue(t, w, "bot") {
		t.Fatal("delivered during backoff")
	}

	rec.mu.Lock()
	rec.up = true
	rec.mu.Unlock()
	r.now = r.now.Add(time.Second)
	if !runDue(t, w, "bot") {
		t.Fatal("no attempt after recovery")
	}
	if rec.hits != 2 || len(rec.got) != 1 {
		t.Fatalf("target took %d of %d deliveries, want 1 of 2", len(rec.got), rec.hits)
	}
	env := rec.got[0]
	if env.Count != 3 || len(env.Coalesced) != 2 || env.State["status"] != "firing" || env.Summary != "cpu: status resolved -> firing (+2 earlier)" {
		t.Fatalf("envelope = %+v", env)
	}
	if rows, _, _ := s.OutboxPage(ctx, store.Delivered, store.Page{Limit: 10}); len(rows) != 3 {
		t.Fatalf("%d rows marked delivered, want 3", len(rows))
	}
}

func TestBackoffIsCappedWithJitter(t *testing.T) {
	w := &Worker{BackoffBase: time.Second, BackoffMax: time.Minute}
	for attempt, want := range map[int]time.Duration{1: time.Second, 3: 4 * time.Second, 10: time.Minute, 500: time.Minute} {
		for range 50 {
			if d := w.backoff(target.Delivery{}, attempt); d < want/2 || d > want {
				t.Fatalf("backoff(%d) = %s, want within [%s, %s]", attempt, d, want/2, want)
			}
		}
	}
	long := &Worker{BackoffBase: 10 * time.Second, BackoffMax: time.Hour}
	if d := long.backoff(target.Delivery{}, 31); d < 30*time.Minute || d > time.Hour {
		t.Fatalf("backoff(31) with a 10s base = %s, want within [30m, 1h]", d)
	}
}

func TestWorkerRunDeadLettersUnknownTargetsWithEmptyTargets(t *testing.T) {
	s, err := store.Open(filepath.Join(t.TempDir(), "rouse.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	now := time.Now()
	if _, err := s.Apply(ctx, now, store.Batch{Updates: []store.Update{{
		Stream: "x", Subject: "x", Targets: []string{"gone"},
		Eval: func(prev transition.Snapshot) (transition.Snapshot, *transition.Transition, error) {
			return transition.Evaluate(prev, transition.Observation{"v": 1}, emitInitialPolicy, now)
		},
	}}}); err != nil {
		t.Fatal(err)
	}
	w := &Worker{Store: s, Targets: map[string]*target.Target{}, Log: slog.New(slog.DiscardHandler)}
	rctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		w.Run(rctx)
		close(done)
	}()

	deadline := time.Now().Add(5 * time.Second)
	for {
		dead, _, _ := s.OutboxPage(ctx, store.Dead, store.Page{Limit: 10})
		if len(dead) == 1 {
			// Also test manual Retry + Notify dead-letters again cleanly.
			if err := s.Retry(ctx, dead[0].ID, time.Now()); err != nil {
				t.Fatal(err)
			}
			w.Notify()
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for unknown target row to go dead")
		}
		time.Sleep(5 * time.Millisecond)
	}
	for {
		dead, _, _ := s.OutboxPage(ctx, store.Dead, store.Page{Limit: 10})
		if len(dead) == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for retried unknown target row to go dead again")
		}
		time.Sleep(5 * time.Millisecond)
	}
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Worker.Run did not exit on cancel with empty Targets")
	}
}

func TestPerTargetWorkersIsolateHeadOfLineBlocking(t *testing.T) {
	startedA, unblockA := make(chan struct{}), make(chan struct{})
	deliveredA := make(chan target.Envelope, 1)
	srvA := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var env target.Envelope
		json.NewDecoder(r.Body).Decode(&env)
		close(startedA)
		<-unblockA
		deliveredA <- env
	}))
	defer srvA.Close()
	var unblockOnce sync.Once
	releaseA := func() { unblockOnce.Do(func() { close(unblockA) }) }
	defer releaseA()

	deliveredB := make(chan target.Envelope, 1)
	srvB := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var env target.Envelope
		json.NewDecoder(r.Body).Decode(&env)
		deliveredB <- env
	}))
	defer srvB.Close()

	s, err := store.Open(filepath.Join(t.TempDir(), "rouse.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	targetA, err := target.New("a", target.Config{Type: "webhook", URL: srvA.URL})
	if err != nil {
		t.Fatal(err)
	}
	targetB, err := target.New("b", target.Config{Type: "webhook", URL: srvB.URL})
	if err != nil {
		t.Fatal(err)
	}

	now := time.Now()
	if _, err := s.Apply(ctx, now, store.Batch{Updates: []store.Update{{
		Stream: "s1", Subject: "s1", Targets: []string{"a", "b"},
		Eval: func(prev transition.Snapshot) (transition.Snapshot, *transition.Transition, error) {
			return transition.Evaluate(prev, transition.Observation{"v": 1}, emitInitialPolicy, now)
		},
	}}}); err != nil {
		t.Fatal(err)
	}

	w := &Worker{
		Store:   s,
		Targets: map[string]*target.Target{"a": targetA, "b": targetB},
		Log:     slog.New(slog.DiscardHandler),
	}
	rctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		w.Run(rctx)
		close(done)
	}()

	// Wait for target A to enter Deliver and block.
	select {
	case <-startedA:
	case <-time.After(5 * time.Second):
		t.Fatal("target A never started delivery")
	}

	// Target B must deliver promptly while target A is still blocked.
	select {
	case env := <-deliveredB:
		if env.Subject != "s1" || env.Target != "b" {
			t.Fatalf("unexpected B envelope: %+v", env)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("target B was blocked by target A")
	}

	// Unblock target A and verify it completes too.
	releaseA()
	select {
	case env := <-deliveredA:
		if env.Subject != "s1" || env.Target != "a" {
			t.Fatalf("unexpected A envelope: %+v", env)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("target A did not complete after unblock")
	}

	deadline := time.Now().Add(5 * time.Second)
	for {
		rows, _, _ := s.OutboxPage(ctx, store.Delivered, store.Page{Limit: 10})
		if len(rows) == 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("expected 2 delivered rows, got %d", len(rows))
		}
		time.Sleep(5 * time.Millisecond)
	}

	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Worker.Run did not exit cleanly")
	}
}

func TestCancelReleasesTheClaim(t *testing.T) {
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
			return transition.Evaluate(prev, transition.Observation{"v": 1}, emitInitialPolicy, now)
		},
	}}}); err != nil {
		t.Fatal(err)
	}
	slow, err := target.New("slow", target.Config{Type: "webhook", URL: srv.URL, DeliveryConfig: target.DeliveryConfig{MaxAttempts: 1}})
	if err != nil {
		t.Fatal(err)
	}
	w := &Worker{
		Store: s, Targets: map[string]*target.Target{"slow": slow},
		Now: func() time.Time { return now }, BackoffBase: time.Second, BackoffMax: time.Minute,
		Log: slog.New(slog.DiscardHandler),
	}

	cctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() { defer close(done); w.Run(cctx) }()
	<-started
	cancel()
	<-done

	pending, _, err := s.OutboxPage(ctx, store.Pending, store.Page{Limit: 10})
	if err != nil || len(pending) != 1 {
		t.Fatalf("pending rows = %+v (err %v), want 1", pending, err)
	}
	if pending[0].Attempts != 0 || pending[0].LastError != "" {
		t.Fatalf("released row = %+v, want attempts=0 and empty last_error", pending[0])
	}
	claim, err := s.Claim(ctx, "slow", now, false)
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
			return transition.Evaluate(prev, transition.Observation{"v": 1}, emitInitialPolicy, now)
		},
	}}}); err != nil {
		t.Fatal(err)
	}

	w := &Worker{Store: s, Targets: map[string]*target.Target{"bot": bot}}
	// Notify on zero-value Worker before Run must not panic or block.
	w.Notify()
	w.Notify()
	if d := w.backoff(target.Delivery{}, 1); d <= 0 {
		t.Fatalf("zero-value worker backoff = %s, want > 0", d)
	}
	stop := run(t, w)
	within(t, "the zero-value worker to deliver", func() bool {
		rows, _, err := s.OutboxPage(ctx, store.Delivered, store.Page{})
		return err == nil && len(rows) == 1
	})
	stop()
	if rec.count() != 1 {
		t.Fatalf("got %d deliveries, want 1", rec.count())
	}
}

func TestInlineWebhookRetriesWithDeterministicIdempotencyAndRuntimeSecretResolution(t *testing.T) {
	secFile := filepath.Join(t.TempDir(), "token.txt")
	if err := os.WriteFile(secFile, []byte("initial-token\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	var mu sync.Mutex
	var attempts []struct {
		auth   string
		idem   string
		bodyID string
	}
	failFirst := true
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		var doc map[string]any
		json.Unmarshal(body, &doc)
		mu.Lock()
		attempts = append(attempts, struct {
			auth   string
			idem   string
			bodyID string
		}{
			auth:   r.Header.Get("Authorization"),
			idem:   r.Header.Get("Idempotency-Key"),
			bodyID: doc["delivery_id"].(string),
		})
		fail := failFirst
		failFirst = false
		mu.Unlock()
		if fail {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	s, err := store.Open(filepath.Join(t.TempDir(), "rouse.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	specBytes, err := json.Marshal(target.WebhookSpec{
		URL:    srv.URL + "/callback",
		Bearer: "file:" + secFile,
		Body:   json.RawMessage(`{"delivery_id":"{{delivery_id}}","ref":"{{ref}}","kind":"{{kind}}"}`),
	})
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 12, 19, 12, 0, 0, 0, time.UTC)
	if ok, _, err := s.InsertWatchWithBaseline(ctx, store.Watch{
		ID: "w_cb", Subject: "http.json:https://example.com/item", Ref: "corr-77",
		Spec: json.RawMessage(`{}`), Origin: store.OriginAPI, Interval: time.Minute, NextPollAt: now, CreatedAt: now,
	}, now, nil); err != nil || !ok {
		t.Fatalf("InsertWatchWithBaseline: ok=%v err=%v", ok, err)
	}
	if _, err := s.Apply(ctx, now, store.Batch{Updates: []store.Update{{
		Stream:        store.WatchStream("w_cb"),
		Subject:       "http.json:https://example.com/item",
		WatchID:       "w_cb",
		WatchRef:      "corr-77",
		Targets:       []string{target.InlineWebhookName},
		WebhookTarget: target.InlineWebhookName,
		Webhook:       specBytes,
		Eval: func(prev transition.Snapshot) (transition.Snapshot, *transition.Transition, error) {
			return transition.Evaluate(prev, transition.Observation{"status": "done"}, emitInitialPolicy, now)
		},
	}}}); err != nil {
		t.Fatal(err)
	}

	w := &Worker{
		Store: s, Targets: map[string]*target.Target{},
		Now: func() time.Time { return now }, BackoffBase: time.Second, BackoffMax: time.Minute,
		Log: slog.New(slog.DiscardHandler),
	}
	// First attempt gets 503.
	if !runDue(t, w, target.InlineWebhookName) {
		t.Fatal("no attempt 1")
	}
	// Rotate secret on disk before retry to prove secret is resolved at delivery time.
	if err := os.WriteFile(secFile, []byte("rotated-token\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	next, ok, err := s.NextAttemptAt(ctx, target.InlineWebhookName)
	if err != nil || !ok {
		t.Fatalf("NextAttemptAt = %v, %v, %v", next, ok, err)
	}
	now = next
	if !runDue(t, w, target.InlineWebhookName) {
		t.Fatal("no attempt 2")
	}

	mu.Lock()
	defer mu.Unlock()
	if len(attempts) != 2 {
		t.Fatalf("got %d attempts, want 2", len(attempts))
	}
	if attempts[0].idem == "" || attempts[0].idem != attempts[1].idem {
		t.Fatalf("idempotency key drifted across retries: %+v", attempts)
	}
	if attempts[0].bodyID != attempts[0].idem || attempts[1].bodyID != attempts[1].idem {
		t.Fatalf("body delivery_id != Idempotency-Key header: %+v", attempts)
	}
	if attempts[0].auth != "Bearer initial-token" || attempts[1].auth != "Bearer rotated-token" {
		t.Fatalf("secret not resolved at delivery time: %+v", attempts)
	}
	if rows, _, _ := s.OutboxPage(ctx, store.Delivered, store.Page{Limit: 10}); len(rows) != 1 {
		t.Fatalf("delivered rows = %d, want 1", len(rows))
	}
}

// A command says with its exit code whether another attempt can help, and
// whether its recipient is gone. Then the wake is dropped, unless its watch has
// more to do.
func TestPermanentFailureGetsOneAttempt(t *testing.T) {
	for name, tc := range map[string]struct {
		code             int
		shared           bool // the watch wakes another target too
		refusals         int  // how often the database refuses to drop
		status           string
		level, permanent string
		spans            []string
	}{
		"any error":        {code: 1, status: store.Pending, level: "WARN", permanent: "false", spans: []string{"queue ok ", "deliver error retry"}},
		"not connected":    {code: 255, status: store.Pending, level: "WARN", permanent: "false", spans: []string{"queue ok ", "deliver error retry"}},
		"permanent":        {code: 65, status: store.Dead, level: "ERROR", permanent: "true", spans: []string{"queue ok ", "deliver error dead", "queue error dead"}},
		"gone":             {code: 67, status: store.Dropped, level: "WARN", permanent: "true", spans: []string{"queue ok ", "deliver ok dropped", "queue ok dropped"}},
		"gone, disk full":  {code: 67, refusals: 2, status: store.Dropped, level: "WARN", permanent: "true", spans: []string{"queue ok ", "deliver ok dropped", "queue ok dropped"}},
		"gone, but shared": {code: 67, shared: true, status: store.Dead, level: "ERROR", permanent: "true", spans: []string{"queue ok ", "deliver error dead", "queue error dead"}},
	} {
		t.Run(name, func(t *testing.T) {
			r := newGoneRig(t, tc.code)
			drop := r.w.Drop
			r.w.Drop = func(ctx context.Context, c *store.Claim, errMsg string) (bool, error) {
				if tc.refusals--; tc.refusals >= 0 {
					return false, errors.New("database or disk is full")
				}
				if tc.shared {
					return false, nil
				}
				return drop(ctx, c, errMsg)
			}
			if !runDue(t, r.w, "agent") {
				t.Fatal("no attempt")
			}
			r.want(tc.status, 1, tc.spans...)
			want := fmt.Sprintf(`level=%s msg="delivery failed" target=agent subject=pr event=2 watch_id=w attempt=1 permanent=%s exit_code=%d err=`, tc.level, tc.permanent, tc.code)
			if !strings.Contains(r.log.String(), want) {
				t.Errorf("log = %s, want %s", r.log.String(), want)
			}
		})
	}
}

// A shutdown that interrupts a drop releases the wakes, and one right after it
// changes nothing.
func TestShutdownDuringADrop(t *testing.T) {
	for name, tc := range map[string]struct {
		early    bool
		status   string
		attempts int
		spans    []string
	}{
		"before the commit": {true, store.Pending, 0, []string{"queue ok ", "deliver error released"}},
		"after the commit":  {false, store.Dropped, 1, []string{"queue ok ", "deliver ok dropped", "queue ok dropped"}},
	} {
		t.Run(name, func(t *testing.T) {
			r := newGoneRig(t, 67)
			cctx, cancel := context.WithTimeout(ctx, time.Minute) // Only without a drop.
			defer cancel()
			drop := r.w.Drop
			r.w.Drop = func(ctx context.Context, c *store.Claim, errMsg string) (bool, error) {
				if tc.early {
					cancel()
				}
				defer cancel()
				return drop(ctx, c, errMsg)
			}
			r.w.Run(cctx)
			r.want(tc.status, tc.attempts, tc.spans...)
			if strings.Contains(r.log.String(), `level=WARN msg="delivery failed"`) == tc.early {
				t.Errorf("log = %s with its wakes %s", r.log.String(), tc.status)
			}
			if _, err := r.s.Watch(ctx, "w"); errors.Is(err, store.ErrNotFound) == tc.early {
				t.Errorf("watch = %v with its wakes %s", err, tc.status)
			}
		})
	}
}

// goneRig has two wakes of an API watch for a command that exits with code.
type goneRig struct {
	*rig
	log, spans bytes.Buffer
}

func newGoneRig(t *testing.T, code int) *goneRig {
	t.Helper()
	r := &goneRig{rig: newRig(t, time.Millisecond)}
	r.w.Log, r.w.Spans = slog.New(slog.NewTextHandler(&r.log, nil)), trace.NewLogger(&r.spans)
	agent, err := target.New("agent", target.Config{
		Type: "exec", Command: []string{"sh", "-c", fmt.Sprintf("exit %d", code)}, Coalesce: true,
		PermanentExitCodes: []int{65}, UnwatchExitCodes: []int{67},
	})
	if err != nil {
		t.Fatal(err)
	}
	r.w.Targets["agent"] = agent
	r.w.Drop = func(ctx context.Context, c *store.Claim, errMsg string) (bool, error) {
		dropped, _, err := r.s.Drop(ctx, c, func(store.Watch) bool { return true }, errMsg)
		return dropped, err
	}
	if _, _, err := r.s.InsertWatchWithBaseline(ctx, store.Watch{ID: "w", Subject: "pr", Spec: json.RawMessage(`{}`), Origin: store.OriginAPI, CreatedAt: r.now}, r.now, nil); err != nil {
		t.Fatal(err)
	}
	for _, status := range []string{"open", "merged"} {
		if _, err := r.s.Apply(ctx, r.now, store.Batch{Updates: []store.Update{{
			Stream: store.WatchStream("w"), Subject: "pr", WatchID: "w", Targets: []string{"agent"},
			Eval: func(prev transition.Snapshot) (transition.Snapshot, *transition.Transition, error) {
				return transition.Evaluate(prev, transition.Observation{"status": status}, emitInitialPolicy, r.now)
			},
		}}}); err != nil {
			t.Fatal(err)
		}
	}
	return r
}

// want checks both rows, and the spans, each as "op status outcome".
func (r *goneRig) want(status string, attempts int, spans ...string) {
	r.t.Helper()
	rows, _, err := r.s.OutboxPage(ctx, "", store.Page{Limit: 10})
	if err != nil || len(rows) != 2 {
		r.t.Fatalf("rows = %+v, %v", rows, err)
	}
	for _, row := range rows {
		if row.Status != status || row.Attempts != attempts {
			r.t.Errorf("row %d is %s after %d attempts, want %s after %d", row.ID, row.Status, row.Attempts, status, attempts)
		}
	}
	var got []string
	for line := range strings.Lines(r.spans.String()) {
		var s struct{ Op, Status, Outcome string }
		if err := json.Unmarshal([]byte(line), &s); err != nil {
			r.t.Fatal(err)
		}
		got = append(got, strings.TrimPrefix(s.Op, "rouse.")+" "+s.Status+" "+s.Outcome)
	}
	if !slices.Equal(got, spans) {
		r.t.Errorf("spans = %q, want %q", got, spans)
	}
}
