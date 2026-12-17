package daemon

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/chhoumann/rouse/internal/api"
	"github.com/chhoumann/rouse/internal/store"
	"github.com/chhoumann/rouse/internal/target"
)

// A hanging target must not delay deliveries to an independent target.
func TestPerTargetOutboxIsolatesHangingTarget(t *testing.T) {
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
		var rows []api.OutboxRow
		h.client.Do(context.Background(), "GET", "/api/v1/outbox", map[string][]string{"status": {"pending"}}, nil, &rows)
		return len(rows) == 2 && rows[0].Attempts >= 1 && rows[1].Attempts >= 1
	})
	h.stop()

	// Simulate both targets crashing mid-delivery (status = delivering in SQLite).
	s, err := store.Open(filepath.Join(dir, "rouse.db"))
	if err != nil {
		t.Fatal(err)
	}
	rows, err := s.Outbox(context.Background(), store.Pending, 10)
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
		var dead []api.OutboxRow
		h.client.Do(context.Background(), "GET", "/api/v1/outbox", map[string][]string{"status": {"dead"}}, nil, &dead)
		return len(dead) == 1 && dead[0].Target == "t2" && dead[0].LastError == `no target named "t2" in config`
	})
}
