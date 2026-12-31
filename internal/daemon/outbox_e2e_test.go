package daemon

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/chhoumann/rouse/internal/api"
	"github.com/chhoumann/rouse/internal/store"
	"github.com/chhoumann/rouse/internal/target"
	"github.com/chhoumann/rouse/internal/transition"
)

// A hanging target must not delay deliveries to an independent target.
func TestPerTargetOutboxIsolatesHangingTarget(t *testing.T) {
	t.Parallel()
	slowStarted, releaseSlow := make(chan struct{}), make(chan struct{})
	var startOnce, releaseOnce sync.Once
	unblockSlow := func() { releaseOnce.Do(func() { close(releaseSlow) }) }

	var slowMu sync.Mutex
	var slowWakes []target.Envelope
	slowSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var env target.Envelope
		json.NewDecoder(r.Body).Decode(&env)
		startOnce.Do(func() { close(slowStarted) })
		<-releaseSlow
		slowMu.Lock()
		slowWakes = append(slowWakes, env)
		slowMu.Unlock()
	}))
	defer slowSrv.Close()
	defer unblockSlow()

	fast := newWakeRecorder(t)
	h := start(t, fmt.Sprintf(`
targets:
  slow: {type: webhook, url: %s}
  fast: {type: webhook, url: %s}
routes:
  - {name: alerts, auth: {type: none}, subject: "{{.rule}}", fields: {status: status}, targets: [slow, fast]}
`, slowSrv.URL, fast.srv.URL))

	if code, out := h.post("/hooks/alerts", http.Header{}, `{"rule":"cpu","status":"firing"}`); code != http.StatusAccepted {
		t.Fatalf("post: %d %v", code, out)
	}

	// Wait until slow has started and is hanging in-flight.
	select {
	case <-slowStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("slow target never started delivery")
	}

	// Fast target must receive its wake promptly while slow is still blocked.
	eventually(t, "fast target delivered while slow hangs", func() bool { return len(fast.got()) == 1 })
	if got := fast.got()[0]; got.Subject != "cpu" || got.Target != "fast" {
		t.Fatalf("fast wake = %+v", got)
	}

	// A second event also delivers to fast immediately without waiting on slow.
	if code, out := h.post("/hooks/alerts", http.Header{}, `{"rule":"cpu","status":"resolved"}`); code != http.StatusAccepted {
		t.Fatalf("second post: %d %v", code, out)
	}
	eventually(t, "fast target got second wake while slow hangs", func() bool { return len(fast.got()) == 2 })

	// Unblock slow and verify it delivers its queued wakes in order.
	unblockSlow()
	eventually(t, "slow target delivered after unblock", func() bool {
		slowMu.Lock()
		defer slowMu.Unlock()
		return len(slowWakes) == 2
	})
	slowMu.Lock()
	defer slowMu.Unlock()
	if slowWakes[0].State["status"] != "firing" || slowWakes[1].State["status"] != "resolved" {
		t.Fatalf("slow wakes out of FIFO order: %+v", slowWakes)
	}
}

// Restarting a daemon after a crash recovers orphaned delivering rows across
// multiple targets immediately (with no lease wait), and dead-letters rows for
// any target removed from config.
func TestCrashRestartRecoversMultiTargetOrphansAndReapsRemovedTarget(t *testing.T) {
	t.Parallel()
	t1 := newWakeRecorder(t)
	t2 := newWakeRecorder(t)
	t1.setDown(true)
	t2.setDown(true)

	cfgBoth := fmt.Sprintf(`
targets:
  t1: {type: webhook, url: %s}
  t2: {type: webhook, url: %s}
routes:
  - {name: alerts, auth: {type: none}, subject: "{{.rule}}", fields: {status: status}, targets: [t1, t2]}
`, t1.srv.URL, t2.srv.URL)

	dir := t.TempDir()
	h := startIn(t, dir, cfgBoth, quiet())
	if code, out := h.post("/hooks/alerts", http.Header{}, `{"rule":"mem","status":"firing"}`); code != http.StatusAccepted {
		t.Fatalf("post: %d %v", code, out)
	}
	eventually(t, "both targets attempted and pending", func() bool {
		rows, _, _ := h.client.OutboxPage(context.Background(), "pending", api.Page{})
		return len(rows) == 2 && rows[0].Attempts >= 1 && rows[1].Attempts >= 1
	})
	h.stop()

	// Simulate both targets crashing mid-delivery (status = delivering in SQLite).
	s, err := store.Open(filepath.Join(dir, "rouse.db"))
	if err != nil {
		t.Fatal(err)
	}
	rows, _, err := s.OutboxPage(context.Background(), store.Pending, store.Page{Limit: 10})
	if err != nil || len(rows) != 2 {
		s.Close()
		t.Fatalf("pending rows = %+v (err %v), want 2", rows, err)
	}
	now := time.Now()
	for _, r := range rows {
		if err := s.Retry(context.Background(), r.ID, now); err != nil {
			s.Close()
			t.Fatal(err)
		}
	}
	for _, tgt := range []string{"t1", "t2"} {
		c, err := s.Claim(context.Background(), tgt, now, false)
		if err != nil || c == nil {
			s.Close()
			t.Fatalf("claim %s for crash simulation: claim=%+v err=%v", tgt, c, err)
		}
	}
	s.Close()

	// Restart with t1 healthy and t2 removed from config.
	t1.setDown(false)
	cfgOnlyT1 := fmt.Sprintf(`
targets:
  t1: {type: webhook, url: %s}
routes:
  - {name: alerts, auth: {type: none}, subject: "{{.rule}}", fields: {status: status}, targets: [t1]}
`, t1.srv.URL)
	h = startIn(t, dir, cfgOnlyT1, quiet())

	eventually(t, "t1 recovered and delivered immediately", func() bool { return len(t1.got()) == 1 })
	if got := t1.got()[0]; got.Subject != "mem" || got.Target != "t1" {
		t.Fatalf("t1 recovered wake = %+v", got)
	}
	eventually(t, "removed target t2 row dead-lettered", func() bool {
		dead, _, _ := h.client.OutboxPage(context.Background(), "dead", api.Page{})
		return len(dead) == 1 && dead[0].Target == "t2" && dead[0].LastError == `no target named "t2" in config`
	})
}

// A recipient that is gone is no fault: whatever has become of the watch that
// wakes it, the wake is dropped, and a health probe sees no dead one.
func TestGoneRecipientDropsItsWakes(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	var value atomic.Int64
	src := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/expired" { // Only its expiry wakes.
			fmt.Fprint(w, `{"v":0}`)
			return
		}
		fmt.Fprintf(w, `{"v":%d}`, value.Load())
	}))
	defer src.Close()
	found := filepath.Join(t.TempDir(), "gone")
	h := start(t, fmt.Sprintf(`
targets:
  chat: {type: exec, command: [sh, -c, "until [ -e '%s' ]; do sleep 0.01; done; exit 67"], unwatch_exit_codes: [67]}
`, found))
	watch := func(name string, spec api.WatchSpec) string {
		spec.Kind, spec.Ref, spec.Fields, spec.Interval, spec.Target = "http.json", src.URL+"/"+name, map[string]string{"v": "v"}, "20ms", "chat"
		return h.watch(spec).ID
	}
	active, unwatched := watch("active", api.WatchSpec{}), watch("unwatched", api.WatchSpec{})
	completed := watch("completed", api.WatchSpec{Policy: api.PolicySpec{AutoComplete: transition.Match{"v": {In: []string{"1"}}}}})
	expired := watch("expired", api.WatchSpec{TTL: "1s"})
	value.Store(1)
	eventually(t, "every wake to be under way", func() bool {
		rows, _, err := h.client.OutboxPage(ctx, "delivering", api.Page{})
		return err == nil && len(rows) == 4
	})
	if err := h.client.DeleteWatch(ctx, unwatched); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(found, nil, 0o600); err != nil {
		t.Fatal(err)
	}

	eventually(t, "every wake to settle", func() bool {
		s, err := h.client.Status(ctx)
		return err == nil && s.Outbox["pending"]+s.Outbox["delivering"] == 0
	})
	s, err := h.client.Status(ctx)
	if err != nil || s.Outbox["dead"] != 0 || !s.Delivery.LastDeadAt.IsZero() || s.Outbox["dropped"] != 4 {
		t.Fatalf("outbox %v, delivery %+v, %v; want 4 dropped wakes and none dead", s.Outbox, s.Delivery, err)
	}
	if rows, _, err := h.client.OutboxPage(ctx, "dropped", api.Page{}); err != nil || len(rows) != 4 || rows[0].Status != "dropped" || rows[0].Attempts != 1 {
		t.Errorf("dropped rows = %+v, %v", rows, err)
	}
	if rows, _, err := h.client.OutboxPage(ctx, "dead", api.Page{}); err != nil || len(rows) != 0 {
		t.Errorf("dead rows = %+v, %v", rows, err)
	}
	if _, _, err := h.client.OutboxPage(ctx, "bogus", api.Page{}); err == nil || !strings.Contains(err.Error(), "dropped") {
		t.Errorf("unknown status: %v, want an error that lists dropped", err)
	}
	if _, err := h.client.Watch(ctx, active); !api.IsNotFound(err) {
		t.Errorf("the active watch: %v, want it gone", err)
	}
	eventually(t, "its poller to go", func() bool { return !h.hasPoller(active) })
	if c, e := h.get(completed).Status, h.get(expired).Status; c != store.Completed || e != store.Expired {
		t.Errorf("the retired watches are %s and %s", c, e)
	}
}

// A command that reports its recipient gone ends the watch behind the wake, but
// only one that wakes nobody else and that the config does not declare. The
// wakes of any other watch, and of a route, are dead.
func TestGoneRecipientUnwatches(t *testing.T) {
	t.Parallel()
	var value atomic.Int64
	src := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintf(w, `{"v":%d}`, value.Load())
	}))
	defer src.Close()
	bot := newWakeRecorder(t)
	h := start(t, fmt.Sprintf(`
targets:
  gone: {type: exec, command: [sh, -c, "exit 67"], unwatch_exit_codes: [67]}
  permanent: {type: exec, command: [sh, -c, "exit 67"], permanent_exit_codes: [67]}
  asleep: {type: exec, command: [sh, -c, "exit 255"], unwatch_exit_codes: [67]}
  bot: {type: webhook, url: %s}
watches:
  - {id: declared, kind: http.json, ref: "%s/declared", fields: {v: v}, target: gone, interval: 20ms}
routes:
  - {name: alerts, auth: {type: none}, subject: "{{.rule}}", fields: {status: status}, targets: [gone]}
`, bot.srv.URL, src.URL))
	watch := func(name string, spec api.WatchSpec) string {
		spec.Kind, spec.Ref, spec.Fields, spec.Interval = "http.json", src.URL+"/"+name, map[string]string{"v": "v"}, "20ms"
		return h.watch(spec).ID
	}
	gone := watch("gone", api.WatchSpec{Target: "gone"})
	kept := map[string]string{
		"declared by the config": "declared",
		"also wakes a webhook":   watch("both", api.WatchSpec{Target: "gone", Webhook: &target.WebhookSpec{Target: "bot"}}),
		"only a permanent error": watch("permanent", api.WatchSpec{Target: "permanent"}),
		"only a transient error": watch("asleep", api.WatchSpec{Target: "asleep"}),
	}
	h.polled("declared")
	value.Store(1)
	if code, out := h.post("/hooks/alerts", http.Header{}, `{"rule":"cpu","status":"firing"}`); code != http.StatusAccepted {
		t.Fatalf("post: %d %v", code, out)
	}

	eventually(t, "the watch to be unwatched", func() bool {
		_, err := h.client.Watch(context.Background(), gone)
		return api.IsNotFound(err)
	})
	eventually(t, "its poller to go", func() bool { return !h.hasPoller(gone) })
	eventually(t, "the other wakes to settle", func() bool {
		dead, _, _ := h.client.OutboxPage(context.Background(), store.Dead, api.Page{})
		return len(dead) == 4 && len(bot.got()) == 1
	})
	for why, id := range kept {
		if w := h.get(id); w.Status != store.Active {
			t.Errorf("watch %s is %s, want active", why, w.Status)
		}
	}
	dead, _, err := h.client.OutboxPage(context.Background(), store.Dead, api.Page{})
	if err != nil {
		t.Fatal(err)
	}
	subjects := map[string]bool{}
	for _, row := range dead {
		subjects[row.Subject] = true
		if row.Attempts != 1 {
			t.Errorf("%s died after %d attempts, want 1", row.Subject, row.Attempts)
		}
	}
	for _, name := range []string{h.get("declared").Subject, h.get(kept["also wakes a webhook"]).Subject, h.get(kept["only a permanent error"]).Subject, "cpu"} {
		if !subjects[name] {
			t.Errorf("the wake for %s is not among the dead: %v", name, subjects)
		}
	}
	eventually(t, "status to show the retries and the deaths", func() bool {
		s, err := h.client.Status(context.Background())
		d := s.Delivery
		return err == nil && d.Retrying == 1 && d.MaxRetryingAttempts > 1 && !d.OldestRetryingAt.IsZero() && !d.LastDeadAt.IsZero()
	})
}
