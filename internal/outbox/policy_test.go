package outbox

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/chhoumann/rouse/internal/diagnostic"
	"github.com/chhoumann/rouse/internal/store"
	"github.com/chhoumann/rouse/internal/target"
	"github.com/chhoumann/rouse/internal/transition"
)

// policyRig delivers to one server, as target "bot" and as inline webhooks.
type policyRig struct {
	t    *testing.T
	s    *store.Store
	w    *Worker
	url  string
	path string
	now  time.Time
}

func newPolicyRig(t *testing.T, cfg target.Config, h http.HandlerFunc) *policyRig {
	t.Helper()
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	r := &policyRig{t: t, url: srv.URL, path: filepath.Join(t.TempDir(), "rouse.db"), now: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
	cfg.Type, cfg.URL = "webhook", srv.URL
	bot, err := target.New("bot", cfg)
	if err != nil {
		t.Fatal(err)
	}
	if r.s, err = store.Open(r.path); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { r.s.Close() })
	r.s.SetNow(func() time.Time { return r.now })
	r.w = &Worker{Store: r.s, Targets: map[string]*target.Target{"bot": bot}, Now: func() time.Time { return r.now }, Log: slog.New(slog.DiscardHandler)}
	return r
}

// enqueue queues wake n of a stream, inline to path if it is not empty.
func (r *policyRig) enqueue(stream string, n int, path string) {
	r.t.Helper()
	u := store.Update{
		Stream: stream, Subject: stream, Targets: []string{"bot"},
		Eval: func(prev transition.Snapshot) (transition.Snapshot, *transition.Transition, error) {
			return transition.Evaluate(prev, transition.Observation{"n": n}, emitInitialPolicy, r.w.now())
		},
	}
	if path != "" {
		u.Targets, u.WebhookTarget = []string{target.InlineWebhookName}, target.InlineWebhookName
		u.Webhook, _ = json.Marshal(target.WebhookSpec{URL: r.url + path})
	}
	if _, err := r.s.Apply(ctx, r.w.now(), store.Batch{Updates: []store.Update{u}}); err != nil {
		r.t.Fatal(err)
	}
}

func (r *policyRig) attempt() {
	r.t.Helper()
	if ok, err := r.w.DeliverOne(ctx, "bot"); !ok || err != nil {
		r.t.Fatalf("DeliverOne = %v, %v", ok, err)
	}
}

// row is the row that was queued nth, from 0.
func (r *policyRig) row(n int) store.OutboxRow {
	r.t.Helper()
	rows, _, err := r.s.OutboxPage(ctx, "", store.Page{Limit: 1000})
	if err != nil || len(rows) <= n {
		r.t.Fatalf("%d rows, %v", len(rows), err)
	}
	return rows[len(rows)-1-n]
}

// run starts the worker on the real clock and stops it when the test ends.
func (r *policyRig) run() (stop func()) {
	r.w.Now = nil
	r.s.SetNow(nil)
	rctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() { defer close(done); r.w.Run(rctx) }()
	stop = func() { cancel(); <-done }
	r.t.Cleanup(stop)
	return stop
}

// within waits long enough for a loaded machine with a slow disk: only a failure
// takes that long.
func within(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for deadline := time.Now().Add(time.Minute); !ok(); time.Sleep(2 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
	}
}

func TestRetryAfterSchedulesTheNextAttempt(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		status     int
		retryAfter string
		dead       bool
		wait       time.Duration // 0 for the plain backoff
	}{
		{413, "", true, 0},
		{413, "later", true, 0},
		{413, "90", false, 90 * time.Second},
		{429, "90", false, 90 * time.Second},
		{503, "604800", false, 7 * 24 * time.Hour},
		{503, "Sat, 03 Jan 2026 00:00:00 GMT", false, 48 * time.Hour},
		{503, "0", false, 0},
		{503, "Wed, 31 Dec 2025 00:00:00 GMT", false, 0},
	} {
		t.Run(fmt.Sprint(tc.status, tc.retryAfter), func(t *testing.T) {
			t.Parallel()
			status := tc.status
			r := newPolicyRig(t, target.Config{}, func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Retry-After", tc.retryAfter)
				w.WriteHeader(status)
			})
			r.enqueue("s", 1, "")
			if !strings.Contains(tc.retryAfter, "GMT") {
				r.now = r.now.Add(700 * time.Microsecond) // The store must not round it down.
			}
			r.attempt()
			row := r.row(0)
			if tc.dead {
				if row.Status != store.Dead || row.Attempts != 1 {
					t.Fatalf("%s after %d attempts, want dead after 1", row.Status, row.Attempts)
				}
				return
			}
			wait := row.NextAttemptAt.Sub(r.now)
			if row.Status != store.Pending || wait < max(tc.wait, DefaultBackoffBase/2) || wait > max(tc.wait, DefaultBackoffBase)+time.Millisecond {
				t.Fatalf("%s, next attempt in %s, want %s", row.Status, wait, tc.wait)
			}
			if tc.wait > 0 {
				r.now = r.now.Add(tc.wait - time.Millisecond)
				if ok, err := r.w.DeliverOne(ctx, "bot"); ok || err != nil {
					t.Fatalf("tried before the receiver asked: %v, %v", ok, err)
				}
			}
			status = http.StatusOK
			r.now = row.NextAttemptAt
			r.attempt()
			if row := r.row(0); row.Status != store.Delivered || row.Attempts != 2 {
				t.Fatalf("%s after %d attempts, want delivered after 2", row.Status, row.Attempts)
			}
		})
	}
}

func refuse(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusServiceUnavailable) }

func TestWithoutALimitAWakeIsRetriedUntilItIsDelivered(t *testing.T) {
	t.Parallel()
	r := newPolicyRig(t, target.Config{}, refuse)
	r.enqueue("s", 1, "")
	db, err := sql.Open("sqlite", r.path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(`UPDATE outbox SET attempts = 100000`); err != nil {
		t.Fatal(err)
	}
	r.now = r.now.Add(365 * 24 * time.Hour)
	r.attempt()
	if row := r.row(0); row.Status != store.Pending || row.Attempts != 100001 {
		t.Fatalf("%s after %d attempts", row.Status, row.Attempts)
	}
}

func TestTargetSetsItsOwnBackoff(t *testing.T) {
	t.Parallel()
	r := newPolicyRig(t, target.Config{DeliveryConfig: target.DeliveryConfig{BackoffBase: "10s", BackoffMax: "30s"}}, refuse)
	r.w.BackoffBase, r.w.BackoffMax = time.Millisecond, time.Millisecond
	r.enqueue("s", 1, "")
	for _, want := range []time.Duration{10 * time.Second, 20 * time.Second, 30 * time.Second, 30 * time.Second} {
		r.attempt()
		next := r.row(0).NextAttemptAt
		if wait := next.Sub(r.now); wait < want/2 || wait > want+time.Millisecond {
			t.Fatalf("waits %s, want %s less up to half", wait, want)
		}
		r.now = next
	}
	// One setting without the other moves the default it conflicts with.
	w := &Worker{}
	if d := w.backoff(target.Delivery{BackoffBase: time.Hour}, 5); d < 30*time.Minute || d > time.Hour {
		t.Errorf("a base of 1h waits %s", d)
	}
	if d := w.backoff(target.Delivery{BackoffMax: 10 * time.Millisecond}, 5); d > 10*time.Millisecond {
		t.Errorf("a maximum of 10ms waits %s", d)
	}
}

func TestRetryDeadline(t *testing.T) {
	t.Parallel()
	t.Run("ends the retries", func(t *testing.T) {
		r := newPolicyRig(t, target.Config{DeliveryConfig: target.DeliveryConfig{RetryDeadline: "1h", BackoffBase: "10m", BackoffMax: "10m"}}, refuse)
		r.enqueue("s", 1, "")
		queued := r.now
		for r.row(0).Status == store.Pending {
			r.attempt()
			if row := r.row(0); row.Status == store.Pending {
				if r.now = row.NextAttemptAt; r.now.Sub(queued) > time.Hour {
					t.Fatalf("an attempt is due %s after the wake was queued", r.now.Sub(queued))
				}
			}
		}
		if age := r.now.Sub(queued); age < 50*time.Minute-time.Second {
			t.Fatalf("given up after %s, long before the deadline", age)
		}
	})
	t.Run("before Retry-After", func(t *testing.T) {
		for after, want := range map[string]string{"3600": store.Pending, "3601": store.Dead} {
			r := newPolicyRig(t, target.Config{DeliveryConfig: target.DeliveryConfig{RetryDeadline: "1h"}}, func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Retry-After", after)
				w.WriteHeader(http.StatusTooManyRequests)
			})
			r.enqueue("s", 1, "")
			r.attempt()
			if got := r.row(0).Status; got != want {
				t.Errorf("Retry-After: %s leaves the wake %s, want %s", after, got, want)
			}
		}
	})
	t.Run("below a millisecond", func(t *testing.T) {
		for deadline, want := range map[string]string{"1s": store.Pending, "999999999ns": store.Dead} {
			r := newPolicyRig(t, target.Config{DeliveryConfig: target.DeliveryConfig{RetryDeadline: deadline, BackoffMax: "1ms"}}, func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Retry-After", "1")
				w.WriteHeader(http.StatusTooManyRequests)
			})
			r.enqueue("s", 1, "")
			r.attempt()
			if got := r.row(0).Status; got != want {
				t.Errorf("a deadline of %s and a Retry-After of 1s leave the wake %s, want %s", deadline, got, want)
			}
		}
	})
	t.Run("of each wake in a backlog", func(t *testing.T) {
		r := newPolicyRig(t, target.Config{Coalesce: true, DeliveryConfig: target.DeliveryConfig{RetryDeadline: "1h"}}, refuse)
		r.enqueue("s", 1, "")
		r.now = r.now.Add(2 * time.Hour)
		r.enqueue("s", 2, "")
		r.attempt()
		if old, young := r.row(0), r.row(1); old.Status != store.Dead || young.Status != store.Pending {
			t.Fatalf("the old wake is %s and the new one %s, want dead and pending", old.Status, young.Status)
		}
	})
}

func TestStoredErrorKeepsTheStartOfALongBody(t *testing.T) {
	t.Parallel()
	r := newPolicyRig(t, target.Config{}, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		io.WriteString(w, "disk quota exceeded "+strings.Repeat("x", 120<<10))
	})
	r.enqueue("s", 1, "")
	r.attempt()
	got := r.row(0).LastError
	if !strings.Contains(got, ": 500 Internal Server Error: disk quota exceeded xxx") || !strings.HasSuffix(got, "x... [truncated]") || len(got) > diagnostic.Max {
		t.Fatalf("stored %d bytes: %.100q ... %q", len(got), got, got[max(len(got)-30, 0):])
	}
}

func TestInlineWebhooksTakeTheirPolicy(t *testing.T) {
	t.Parallel()
	r := newPolicyRig(t, target.Config{}, func(_ http.ResponseWriter, req *http.Request) {
		io.Copy(io.Discard, req.Body)
		<-req.Context().Done()
	})
	r.w.Inline = target.Delivery{Timeout: 50 * time.Millisecond, MaxAttempts: 1}
	r.enqueue("s", 1, "/hangs")
	if ok, err := r.w.DeliverOne(ctx, target.InlineWebhookName); !ok || err != nil {
		t.Fatalf("DeliverOne = %v, %v", ok, err)
	}
	if row := r.row(0); row.Status != store.Dead || !strings.Contains(row.LastError, "deadline exceeded") {
		t.Fatalf("row = %+v", row)
	}
}

// One receiver that hangs must not hold up another watch, neither through a
// shared target nor through inline webhooks, which all share one name.
func TestSlowStreamDoesNotBlockOthers(t *testing.T) {
	t.Parallel()
	for _, inline := range []bool{false, true} {
		t.Run(fmt.Sprintf("inline=%v", inline), func(t *testing.T) {
			t.Parallel()
			release := make(chan struct{})
			var hanging atomic.Int32
			r := newPolicyRig(t, target.Config{}, func(w http.ResponseWriter, req *http.Request) {
				var env target.Envelope
				json.NewDecoder(req.Body).Decode(&env)
				if strings.HasPrefix(env.Subject, "slow") {
					hanging.Add(1)
					<-release
				}
			})
			path := func(stream string) string {
				if inline {
					return "/" + stream
				}
				return ""
			}
			const slow = 8
			for i := range slow {
				r.enqueue(fmt.Sprint("slow", i), 1, path("slow"))
			}
			stop := r.run()
			defer stop()
			defer close(release)
			within(t, "every slow stream to hang", func() bool { return hanging.Load() == slow })
			for n := range 3 {
				r.enqueue("fast", n, path("fast"))
				r.w.Notify()
			}
			within(t, "the fast stream", func() bool {
				rows, _, _ := r.s.OutboxPage(ctx, store.Delivered, store.Page{Limit: 100})
				return len(rows) == 3
			})
			if n := hanging.Load(); n != slow {
				t.Fatalf("%d slow deliveries, want still %d", n, slow)
			}
		})
	}
}

// Wakes of one stream arrive in order and never two at once, also when some
// fail, while other streams of the same target do overlap.
func TestStreamsStayInOrderWhileTheyOverlap(t *testing.T) {
	t.Parallel()
	const streams, wakes = 4, 6
	var mu sync.Mutex
	got, busy, tries := map[string][]string{}, map[string]bool{}, map[string]int{}
	var arrived atomic.Int32
	together := make(chan struct{})
	r := newPolicyRig(t, target.Config{}, func(w http.ResponseWriter, req *http.Request) {
		var env target.Envelope
		json.NewDecoder(req.Body).Decode(&env)
		n := fmt.Sprint(env.State["n"])
		mu.Lock()
		if busy[env.Subject] {
			t.Errorf("two deliveries of %s at once", env.Subject)
		}
		busy[env.Subject] = true
		tries[env.Subject+n]++
		first := tries[env.Subject+n] == 1
		mu.Unlock()
		if first && n == "0" {
			// The first wake of each stream waits for those of all others, with its
			// own successors queued behind it.
			if arrived.Add(1) == streams {
				close(together)
			}
			<-together
		}
		mu.Lock()
		defer mu.Unlock()
		delete(busy, env.Subject)
		if first && env.EventID%3 == 0 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		got[env.Subject] = append(got[env.Subject], n)
	})
	r.w.BackoffBase, r.w.BackoffMax = 5*time.Millisecond, 5*time.Millisecond
	for n := range wakes {
		for s := range streams {
			r.enqueue(fmt.Sprint("s", s), n, "")
		}
	}
	stop := r.run()
	defer stop()
	defer func() {
		if arrived.Load() < streams {
			close(together) // Failed: let the server close.
		}
	}()
	within(t, "every wake", func() bool {
		rows, _, _ := r.s.OutboxPage(ctx, store.Delivered, store.Page{Limit: 1000})
		return len(rows) == streams*wakes
	})
	mu.Lock()
	defer mu.Unlock()
	for s := range streams {
		if order := strings.Join(got[fmt.Sprint("s", s)], " "); order != "0 1 2 3 4 5" {
			t.Errorf("stream %d arrived as %s", s, order)
		}
	}
}

func TestConcurrencyCapsATarget(t *testing.T) {
	t.Parallel()
	for _, limit := range []int32{1, 3} {
		t.Run(fmt.Sprint(limit), func(t *testing.T) {
			t.Parallel()
			var inFlight atomic.Int32
			release := make(chan struct{})
			r := newPolicyRig(t, target.Config{DeliveryConfig: target.DeliveryConfig{Concurrency: int(limit)}}, func(http.ResponseWriter, *http.Request) {
				if n := inFlight.Add(1); n > limit {
					t.Errorf("%d deliveries at once, want at most %d", n, limit)
				}
				<-release
				inFlight.Add(-1)
			})
			for s := range 6 {
				r.enqueue(fmt.Sprint("s", s), 1, "")
			}
			stop := r.run()
			defer stop()
			free := sync.OnceFunc(func() { close(release) })
			defer free()
			within(t, "the target to fill up", func() bool { return inFlight.Load() == limit })
			r.w.Notify()
			time.Sleep(100 * time.Millisecond) // Room for one too many.
			if rows, _, err := r.s.OutboxPage(ctx, store.Delivering, store.Page{Limit: 100}); err != nil || len(rows) != int(limit) {
				t.Errorf("%d wakes claimed, %v, want %d", len(rows), err, limit)
			}
			free()
			within(t, "every wake", func() bool {
				rows, _, _ := r.s.OutboxPage(ctx, store.Delivered, store.Page{Limit: 100})
				return len(rows) == 6
			})
		})
	}
}

func TestShutdownReleasesEveryDeliveryInFlight(t *testing.T) {
	t.Parallel()
	var hanging atomic.Int32
	r := newPolicyRig(t, target.Config{}, func(_ http.ResponseWriter, req *http.Request) {
		io.Copy(io.Discard, req.Body)
		hanging.Add(1)
		<-req.Context().Done()
	})
	for s := range 5 {
		r.enqueue(fmt.Sprint("s", s), 1, "")
	}
	stop := r.run()
	within(t, "every delivery to hang", func() bool { return hanging.Load() == 5 })
	stop()
	for n := range 5 {
		if row := r.row(n); row.Status != store.Pending || row.Attempts != 0 {
			t.Errorf("row %d is %s after %d attempts, want it released", n, row.Status, row.Attempts)
		}
	}
}

// A database that refuses claims for a while must be asked again, without a new
// wake to prompt it, and not in a busy loop.
func TestClaimIsRetriedAfterAStoreError(t *testing.T) {
	t.Parallel()
	r := newPolicyRig(t, target.Config{}, func(http.ResponseWriter, *http.Request) {})
	r.w.BackoffBase, r.w.BackoffMax = 100*time.Millisecond, 100*time.Millisecond
	var refused atomic.Int32
	r.w.Log = slog.New(slog.NewTextHandler(writerFunc(func(p []byte) (int, error) {
		refused.Add(1)
		return len(p), nil
	}), &slog.HandlerOptions{Level: slog.LevelError}))
	db, err := sql.Open("sqlite", r.path+"?_pragma=busy_timeout(5000)")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(`CREATE TRIGGER refuse BEFORE UPDATE OF status ON outbox WHEN NEW.status = 'delivering'
		BEGIN SELECT RAISE(ABORT, 'database or disk is full'); END`); err != nil {
		t.Fatal(err)
	}
	r.enqueue("s", 1, "")
	started := time.Now()
	r.run()
	within(t, "some refusals", func() bool { return refused.Load() >= 3 })
	// Each wait is at least half of 100ms.
	if n, most := refused.Load(), int32(time.Since(started)/(50*time.Millisecond))+1; n > most {
		t.Errorf("%d claims in %s, want at most %d", n, time.Since(started), most)
	}
	if _, err := db.Exec(`DROP TRIGGER refuse`); err != nil {
		t.Fatal(err)
	}
	within(t, "the wake", func() bool { return r.row(0).Status == store.Delivered })
}

// A claim whose commit fails was never made, so its wake may not go out.
func TestFailedClaimCommitSendsNothing(t *testing.T) {
	t.Parallel()
	var sent, refused atomic.Int32
	r := newPolicyRig(t, target.Config{}, func(http.ResponseWriter, *http.Request) { sent.Add(1) })
	r.w.BackoffBase, r.w.BackoffMax = 20*time.Millisecond, 20*time.Millisecond
	r.w.Log = slog.New(slog.NewTextHandler(writerFunc(func(p []byte) (int, error) {
		refused.Add(1)
		return len(p), nil
	}), &slog.HandlerOptions{Level: slog.LevelError}))
	db, err := sql.Open("sqlite", r.path+"?_pragma=busy_timeout(5000)")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	// The violation is deferred, so the claim's statements succeed.
	if _, err := db.Exec(`CREATE TABLE parent (id INTEGER PRIMARY KEY);
		CREATE TABLE child (parent INTEGER REFERENCES parent(id) DEFERRABLE INITIALLY DEFERRED);
		CREATE TRIGGER refuse AFTER UPDATE OF status ON outbox WHEN NEW.status = 'delivering'
		BEGIN INSERT INTO child VALUES (1); END`); err != nil {
		t.Fatal(err)
	}
	r.enqueue("s", 1, "")
	if claim, err := r.s.Claim(ctx, "bot", r.now, false); err == nil || claim != nil {
		t.Fatalf("Claim = %+v, %v, want no claim and an error", claim, err)
	}
	stop := r.run()
	within(t, "some refusals", func() bool { return refused.Load() >= 3 })
	if n, row := sent.Load(), r.row(0); n != 0 || row.Status != store.Pending || row.Attempts != 0 {
		t.Fatalf("sent %d times while the wake is %s after %d attempts", n, row.Status, row.Attempts)
	}
	if _, err := db.Exec(`DROP TRIGGER refuse`); err != nil {
		t.Fatal(err)
	}
	within(t, "the wake", func() bool { return r.row(0).Status == store.Delivered })
	stop()
	if n, row := sent.Load(), r.row(0); n != 1 || row.Attempts != 1 {
		t.Fatalf("sent %d times in %d attempts, want once", n, row.Attempts)
	}
}

// An operator who retries a dead wake makes that one due, and not a later one
// whose receiver asked to wait.
func TestRetryDoesNotPullInADeferredWake(t *testing.T) {
	t.Parallel()
	for _, coalesce := range []bool{true, false} {
		t.Run(fmt.Sprintf("coalesce=%v", coalesce), func(t *testing.T) {
			t.Parallel()
			var got [][]int64
			status := http.StatusGone
			r := newPolicyRig(t, target.Config{Coalesce: coalesce}, func(w http.ResponseWriter, req *http.Request) {
				var env target.Envelope
				json.NewDecoder(req.Body).Decode(&env)
				var ids []int64
				for _, e := range env.Coalesced {
					ids = append(ids, e.EventID)
				}
				got = append(got, append(ids, env.EventID))
				w.Header().Set("Retry-After", "3600")
				w.WriteHeader(status)
			})
			r.enqueue("s", 1, "")
			r.attempt() // Event 1 is dead.
			status = http.StatusTooManyRequests
			r.enqueue("s", 2, "")
			r.attempt() // Event 2 waits an hour.
			waits := r.row(1).NextAttemptAt
			status = http.StatusOK
			r.enqueue("s", 3, "")
			if err := r.s.Retry(ctx, r.row(0).ID, r.now); err != nil {
				t.Fatal(err)
			}
			got = nil
			drain := func() {
				for {
					if ok, err := r.w.DeliverOne(ctx, "bot"); err != nil {
						t.Fatal(err)
					} else if !ok {
						return
					}
				}
			}
			drain()
			r.now = waits.Add(-time.Millisecond)
			drain()
			if want := [][]int64{{1}}; !slices.EqualFunc(got, want, slices.Equal[[]int64]) {
				t.Fatalf("before event 2 is due the target got %v, want %v", got, want)
			}
			if at, ok, err := r.s.NextAttemptAt(ctx, "bot"); err != nil || !ok || !at.Equal(waits) {
				t.Fatalf("next attempt at %v, %v, %v, want %v", at, ok, err, waits)
			}
			r.now = waits
			drain()
			want := [][]int64{{1}, {2, 3}}
			if !coalesce {
				want = [][]int64{{1}, {2}, {3}}
			}
			if !slices.EqualFunc(got, want, slices.Equal[[]int64]) {
				t.Fatalf("the target got %v, want %v", got, want)
			}
		})
	}
}

// A receiver that switches protocols and then holds the connection open must not
// hold up a shutdown.
func TestShutdownDoesNotWaitForASwitchedProtocol(t *testing.T) {
	t.Parallel()
	for name, body := range map[string]string{"empty": "", "8192 bytes": strings.Repeat("x", 8192)} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			answered, release := make(chan struct{}, 100), make(chan struct{})
			r := newPolicyRig(t, target.Config{}, func(w http.ResponseWriter, req *http.Request) {
				io.Copy(io.Discard, req.Body)
				conn, _, err := w.(http.Hijacker).Hijack()
				if err != nil {
					t.Error(err)
					return
				}
				defer conn.Close()
				io.WriteString(conn, "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: x\r\n\r\n"+body)
				answered <- struct{}{}
				<-release // The peer never closes first.
			})
			r.w.BackoffBase, r.w.BackoffMax = time.Hour, time.Hour
			r.enqueue("s", 1, "")
			stop := r.run()
			free := sync.OnceFunc(func() { close(release) })
			defer free()
			<-answered
			time.Sleep(200 * time.Millisecond) // The client has the 101 by now, and would be reading on.
			stopped := make(chan struct{})
			go func() { defer close(stopped); stop() }()
			select {
			case <-stopped:
			case <-time.After(20 * time.Second):
				free()
				t.Fatal("the shutdown waits for the receiver to close the connection")
			}
			if row := r.row(0); row.Status != store.Pending {
				t.Errorf("the wake is %s, want it pending", row.Status)
			}
		})
	}
}

// A delivery that is over must end, however long the worker keeps claiming. Not
// parallel, since it looks at the goroutines of the whole process.
func TestFinishedDeliveriesDoNotPileUp(t *testing.T) {
	const streams, wakes = 20, 3
	blocked := regexp.MustCompile(`goroutine \d+[^\[]*\[chan send[^\n]*\n(?:[^\n]+\n)*?[^\n]*\(\*Worker\)\.runTarget`)
	var most, requests atomic.Int32
	last := make(chan struct{})
	r := newPolicyRig(t, target.Config{}, func(http.ResponseWriter, *http.Request) {
		buf := make([]byte, 4<<20)
		n := int32(len(blocked.FindAll(buf[:runtime.Stack(buf, true)], -1)))
		for m := most.Load(); n > m && !most.CompareAndSwap(m, n); m = most.Load() {
		}
		if requests.Add(1) == streams*wakes {
			close(last)
		}
	})
	for n := range wakes {
		for s := range streams {
			r.enqueue(fmt.Sprint("s", s), n, "")
		}
	}
	r.run()
	<-last // However long the disk takes. Only the deadline of the test run bounds it.
	if n := most.Load(); n > 0 {
		t.Errorf("%d finished deliveries wait for the worker", n)
	}
}
