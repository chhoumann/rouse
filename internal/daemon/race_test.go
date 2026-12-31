package daemon

import (
	"context"
	"database/sql"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/chhoumann/rouse/internal/api"
	"github.com/chhoumann/rouse/internal/store"
	"github.com/chhoumann/rouse/internal/target"
)

const foldRoute = `
targets:
  bot: {type: webhook, url: %s}
routes:
  - {name: hooks, auth: {type: none}, delivery_header: X-Id, subject: "{{.subject}}", fields: {s: s}, targets: [bot], fold: true}
`

// foldSource serves {"s":"open"} until answer replaces the handler.
type foldSource struct {
	*httptest.Server
	gets   atomic.Int32
	answer atomic.Pointer[http.HandlerFunc]
}

func newFoldSource(t *testing.T) *foldSource {
	s := &foldSource{}
	s.set(func(w http.ResponseWriter, r *http.Request) { fmt.Fprint(w, `{"s":"open"}`) })
	s.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.gets.Add(1)
		(*s.answer.Load())(w, r)
	}))
	t.Cleanup(s.Close)
	return s
}

func (s *foldSource) set(h http.HandlerFunc) { s.answer.Store(&h) }

func (s *foldSource) spec(interval string) api.WatchSpec {
	return api.WatchSpec{Kind: "http.json", Ref: s.URL, Fields: map[string]string{"s": "s"}, Target: "bot", Interval: interval, ExternalRef: "job"}
}

func (h *harness) fold(subject string) (nudged, transitions float64) {
	h.t.Helper()
	code, out := h.post("/hooks/hooks", http.Header{"X-Id": {"d1"}}, fmt.Sprintf(`{"subject":%q,"s":"merged"}`, subject))
	if code != http.StatusAccepted {
		h.t.Fatalf("hook answered %d %v", code, out)
	}
	return out["nudged"].(float64), out["transitions"].(float64)
}

func routeWakes(bot *wakeRecorder) int {
	n := 0
	for _, w := range bot.got() {
		if w.Route == "hooks" && w.State["s"] == "merged" {
			n++
		}
	}
	return n
}

// A folded delivery is the watch's to report. If the watch goes before a poll
// could, the route reports it.
func TestFoldedDeliverySurvivesItsWatch(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		ttl    string
		retire func(h *harness, w api.Watch)
	}{
		"unwatched": {retire: func(h *harness, w api.Watch) {
			if err := h.client.DeleteWatch(context.Background(), w.ID); err != nil {
				h.t.Fatal(err)
			}
		}},
		"unwatched by ref": {retire: func(h *harness, w api.Watch) {
			if _, err := h.client.DeleteWatchByRef(context.Background(), "job"); err != nil {
				h.t.Fatal(err)
			}
		}},
		"expired": {ttl: "30m", retire: func(h *harness, w api.Watch) {
			h.pass(45 * time.Minute)
			eventually(h.t, "the watch to expire", func() bool { return h.get(w.ID).Status == store.Expired })
		}},
	} {
		t.Run(name, func(t *testing.T) {
			src, bot := newFoldSource(t), newWakeRecorder(t)
			h := start(t, fmt.Sprintf(foldRoute, bot.srv.URL))
			spec := src.spec("1h")
			spec.TTL = tc.ttl
			w := h.watch(spec)
			src.set(func(w http.ResponseWriter, r *http.Request) { <-r.Context().Done() })
			if nudged, transitions := h.fold(w.Subject); nudged != 1 || transitions != 0 {
				t.Fatalf("fold: nudged %v, transitions %v", nudged, transitions)
			}
			tc.retire(h, w)
			eventually(t, "the folded delivery to wake the route's target", func() bool { return routeWakes(bot) == 1 })
		})
	}
}

// The watch and the route share a target, so a fold must still cause one wake.
func TestFoldedDeliveryReportedByItsWatchWakesOnce(t *testing.T) {
	t.Parallel()
	src, bot := newFoldSource(t), newWakeRecorder(t)
	h := start(t, fmt.Sprintf(foldRoute, bot.srv.URL))
	w := h.watch(src.spec("1h"))
	src.set(func(w http.ResponseWriter, r *http.Request) { fmt.Fprint(w, `{"s":"merged"}`) })
	h.fold(w.Subject)
	eventually(t, "the watch to report the change", func() bool { return len(bot.got()) == 1 })
	if err := h.client.DeleteWatch(context.Background(), w.ID); err != nil {
		t.Fatal(err)
	}
	rows, _, err := h.d.store.OutboxPage(context.Background(), "", store.Page{Limit: 10})
	if err != nil || len(rows) != 1 || rows[0].WatchID != w.ID {
		t.Fatalf("outbox = %+v (err %v), want only the watch's wake", rows, err)
	}
}

// An upstream that asked to wait, or that a watch backs off from, is left
// alone. The delivery then wakes through its route.
func TestFoldLeavesAHeldWatchAlone(t *testing.T) {
	t.Parallel()
	for name, fail := range map[string]http.HandlerFunc{
		"rate limited": func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Retry-After", "3600")
			w.WriteHeader(http.StatusTooManyRequests)
		},
		"rate limited for no stated time": func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusTooManyRequests) },
		"backing off":                     func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusNotFound) },
	} {
		t.Run(name, func(t *testing.T) {
			src, bot := newFoldSource(t), newWakeRecorder(t)
			h := start(t, fmt.Sprintf(foldRoute, bot.srv.URL))
			w := h.watch(src.spec("1h"))
			src.set(fail)
			h.makeDue(w.ID)
			eventually(t, "the failed poll", func() bool { return h.get(w.ID).LastError != "" })
			held, gets := h.get(w.ID).NextPollAt, src.gets.Load()
			h.fold(w.Subject)
			eventually(t, "the delivery to wake the route's target", func() bool { return routeWakes(bot) == 1 })
			if next := h.get(w.ID).NextPollAt; !next.Equal(held) || src.gets.Load() != gets {
				t.Fatalf("the fold polled a held upstream: next poll %v, was %v; %d requests, were %d", next, held, src.gets.Load(), gets)
			}
		})
	}
}

// A nudge outlives the transient failure of the poll it landed in.
func TestFoldDuringAFailingPollPollsAgain(t *testing.T) {
	t.Parallel()
	src, bot := newFoldSource(t), newWakeRecorder(t)
	h := start(t, fmt.Sprintf(foldRoute, bot.srv.URL))
	w := h.watch(src.spec("1h"))
	arrived, release := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	src.set(func(w http.ResponseWriter, r *http.Request) {
		src.set(func(w http.ResponseWriter, r *http.Request) { fmt.Fprint(w, `{"s":"merged"}`) })
		close(arrived)
		<-release
		w.WriteHeader(http.StatusBadGateway)
	})
	h.makeDue(w.ID)
	<-arrived
	if nudged, _ := h.fold(w.Subject); nudged != 1 {
		t.Fatalf("nudged %v watches", nudged)
	}
	unblock()
	eventually(t, "the watch to poll again and report the change", func() bool {
		return slices.ContainsFunc(h.events(w.Subject), func(e api.Event) bool { return e.WatchID == w.ID })
	})
}

// makeDue has the poll loop poll a watch now.
func (h *harness) makeDue(id string) {
	h.t.Helper()
	h.exec(`UPDATE watches SET next_poll_at = 1 WHERE id = ?`, id)
	signal(h.d.pollWake)
}

func (h *harness) exec(query string, args ...any) {
	h.t.Helper()
	db, err := sql.Open("sqlite", h.d.cfg.DB+"?_pragma=busy_timeout(5000)")
	if err != nil {
		h.t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(query, args...); err != nil {
		h.t.Fatal(err)
	}
}

// The poll loop may hold a claim on a watch whose earlier poll is still running
// when the watch is unwatched. The claim must not start a second poll.
func TestUnwatchDuringAPollKeepsPollsSerial(t *testing.T) {
	t.Parallel()
	src, bot := newFoldSource(t), newWakeRecorder(t)
	h := start(t, fmt.Sprintf(foldRoute, bot.srv.URL))
	w := h.watch(src.spec("1h"))
	arrived, release := make(chan struct{}, 2), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	src.set(func(w http.ResponseWriter, r *http.Request) {
		arrived <- struct{}{}
		<-release
		fmt.Fprint(w, `{"s":"open"}`)
	})
	h.makeDue(w.ID)
	<-arrived
	claimed, err := h.d.store.Watch(context.Background(), w.ID)
	if err != nil {
		t.Fatal(err)
	}
	if err := h.client.DeleteWatch(context.Background(), w.ID); err != nil {
		t.Fatal(err)
	}
	h.d.startPoll(context.Background(), claimed) // The loop's next step.
	unblock()
	h.d.polls.Wait()
	if n := src.gets.Load(); n != 2 { // The baseline and the poll that was running.
		t.Fatalf("the source got %d requests, want 2: the claim started a second poll", n)
	}
	if h.hasPoller(w.ID) {
		t.Fatal("the unwatched watch kept its poller")
	}
}

// A config watch whose lifetime is extended after it ran out watches again,
// and still knows the state it last saw.
func TestExtendingAnExpiredConfigWatchRevivesIt(t *testing.T) {
	t.Parallel()
	src, bot := newFoldSource(t), newWakeRecorder(t)
	dir := t.TempDir()
	cfg := func(lifetime string) string {
		return fmt.Sprintf("targets:\n  bot: {type: webhook, url: %s}\nwatches:\n  - {id: job, kind: http.json, ref: %q, target: bot, fields: {s: s}, interval: 20ms%s}\n", bot.srv.URL, src.URL, lifetime)
	}
	h := startIn(t, dir, cfg(", ttl: 1h"), quiet())
	h.polled("job") // It must see a state before it runs out.
	h.pass(2 * time.Hour)
	eventually(t, "the watch to expire", func() bool { return h.get("job").Status == store.Expired })
	h.stop()

	opts := quiet()
	opts.Now = h.clock.now
	h = startIn(t, dir, cfg(", ttl: 1h"), opts)
	if got := h.get("job").Status; got != store.Expired {
		t.Fatalf("a restart with the same ttl made the watch %s", got)
	}
	h.stop()

	src.set(func(w http.ResponseWriter, r *http.Request) { fmt.Fprint(w, `{"s":"merged"}`) })
	h = startIn(t, dir, cfg(", ttl: 24h"), opts)
	if got := h.get("job").Status; got != store.Active {
		t.Fatalf("the watch with 24h to live is %s", got)
	}
	eventually(t, "the change since the expiry", func() bool {
		return slices.ContainsFunc(bot.got(), func(e target.Envelope) bool { return e.State["s"] == "merged" })
	})
}

// A child process that is just starting holds a copy of every descriptor. The
// lock must hold while its daemon runs, and go when it closes, copy or not.
func TestCloseReleasesTheLockHeldByACopiedDescriptor(t *testing.T) {
	t.Parallel()
	cfg := testConfig(t)
	d, err := New(cfg, quiet())
	if err != nil {
		t.Fatal(err)
	}
	child, err := syscall.Dup(int(d.lock.Fd()))
	if err != nil {
		t.Fatal(err)
	}
	defer syscall.Close(child)
	if second, err := New(cfg, quiet()); err == nil {
		second.Close()
		t.Fatal("a second daemon opened the database of a running one")
	}
	d.Close()
	if d, err = New(cfg, quiet()); err != nil {
		t.Fatalf("reopen after close: %v", err)
	}
	d.Close()
}
