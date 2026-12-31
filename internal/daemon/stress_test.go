package daemon

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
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

// flakyTarget refuses every fifth wake and keeps the ones it takes.
func flakyTarget(t *testing.T) *wakeRecorder {
	r := &wakeRecorder{}
	var hits atomic.Int64
	r.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if hits.Add(1)%5 == 0 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		var env target.Envelope
		if err := json.NewDecoder(req.Body).Decode(&env); err != nil {
			t.Error(err)
		}
		r.mu.Lock()
		r.wakes = append(r.wakes, env)
		r.mu.Unlock()
	}))
	t.Cleanup(r.srv.Close)
	return r
}

// Webhooks, their duplicates, folds, polls, both kinds of target, expiry,
// completion, unwatching, operator retries, pruning and reads all overlap on
// one daemon. Whatever the interleaving, the history it leaves must add up.
// Not parallel: its load is its own.
func TestConcurrentLifecycleKeepsEveryTransitionOnce(t *testing.T) {
	const (
		subjects, perSubject = 3, 12
		perGroup             = 5
		maxNoisy             = 2
	)
	var polls atomic.Int64
	var finish atomic.Bool
	src := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := polls.Add(1)
		v := fmt.Sprint(n / 20)
		if finish.Load() && !strings.HasPrefix(r.URL.Path, "/cancelled/") {
			v = "done"
		}
		fmt.Fprintf(w, `{"v":%q,"note":%d}`, v, n)
	}))
	defer src.Close()

	fifo, coalesced := flakyTarget(t), flakyTarget(t)
	opts := quiet()
	opts.BackoffBase, opts.BackoffMax = time.Millisecond, 5*time.Millisecond
	h := startIn(t, t.TempDir(), fmt.Sprintf(`
targets:
  fifo: {type: webhook, url: %s}
  coalesced: {type: webhook, url: %s, coalesce: true}
routes:
  - {name: alerts, auth: {type: none}, delivery_header: X-Id, subject: "{{.subject}}", fields: {v: v}, targets: [fifo, coalesced]}
  - {name: nudge, auth: {type: none}, subject: "{{.subject}}", fields: {v: v}, targets: [fifo], fold: true}
`, fifo.srv.URL, coalesced.srv.URL), opts)
	ctx := context.Background()

	watch := func(group string, i int, ttl string) string {
		return h.watch(api.WatchSpec{
			Kind: "http.json", Ref: fmt.Sprintf("%s/%s/%d", src.URL, group, i), Target: []string{"fifo", "coalesced"}[i%2],
			Fields: map[string]string{"v": "v", "note": "note"}, Interval: "10ms", TTL: ttl, ExternalRef: fmt.Sprintf("%s-%d", group, i),
			Policy: api.PolicySpec{
				Noisy: []string{"note"}, MaxNoisyWakes: new(maxNoisy),
				AutoComplete: transition.Match{"v": {In: []string{"done"}}},
			},
		}).ID
	}
	byGroup := map[string][]string{}
	for i := range perGroup {
		byGroup["completed"] = append(byGroup["completed"], watch("completed", i, ""))
		byGroup["cancelled"] = append(byGroup["cancelled"], watch("cancelled", i, ""))
		// These run out while others complete, so some do both at once.
		byGroup["expired"] = append(byGroup["expired"], watch("expired", i, fmt.Sprintf("%dms", 400+100*i)))
	}

	var ingest, background sync.WaitGroup
	for s := range subjects {
		for n := range perSubject {
			for range 2 { // Each delivery races its own duplicate.
				ingest.Go(func() {
					code, _ := h.post("/hooks/alerts", http.Header{"X-Id": {fmt.Sprintf("%d-%d", s, n)}}, fmt.Sprintf(`{"subject":"alert-%d","v":"v%d"}`, s, n))
					if code != http.StatusAccepted && code != http.StatusOK {
						t.Errorf("hook answered %d", code)
					}
				})
			}
		}
	}
	for i := range perGroup {
		ingest.Go(func() {
			subject := h.get(byGroup["completed"][i]).Subject
			h.post("/hooks/nudge", http.Header{}, fmt.Sprintf(`{"subject":%q,"v":"x"}`, subject))
		})
	}
	stop := make(chan struct{})
	repeat := func(every time.Duration, f func()) {
		background.Go(func() {
			for {
				select {
				case <-stop:
					return
				case <-time.After(every):
					f()
				}
			}
		})
	}
	repeat(100*time.Millisecond, func() { h.d.pruneOnce(ctx) })
	repeat(10*time.Millisecond, func() {
		if _, err := h.client.Status(ctx); err != nil {
			t.Error(err)
		}
	})
	repeat(10*time.Millisecond, func() {
		rows, _, err := h.d.store.OutboxPage(ctx, store.Pending, store.Page{Limit: 1})
		if err != nil {
			t.Error(err)
		}
		for _, r := range rows {
			h.d.store.Retry(ctx, r.ID, h.d.now()) // The worker may have claimed it since.
		}
	})

	ingest.Wait()
	reaches(t, 100, "polls", func() int { return int(polls.Load()) })
	for i := range perGroup {
		ingest.Go(func() {
			if _, err := h.client.DeleteWatchByRef(ctx, fmt.Sprintf("cancelled-%d", i)); err != nil {
				t.Error(err)
			}
		})
	}
	finish.Store(true)
	ingest.Wait()
	const watches = 3 * perGroup
	reaches(t, watches, "watches retired", func() int {
		active, err := h.d.store.WatchesFiltered(ctx, "", store.Active)
		if err != nil {
			t.Fatal(err)
		}
		return watches - len(active)
	})
	close(stop)
	background.Wait()
	// A slow host may take a while, but a stuck row stops the count.
	for left := -1; left != 0; {
		before := left
		eventually(t, fmt.Sprintf("the outbox to drain below %d", before), func() bool {
			c, err := h.d.store.Counts(ctx)
			left = c.Outbox[store.Pending] + c.Outbox[store.Delivering]
			return err == nil && (left < before || before < 0 || left == 0)
		})
	}
	h.stop()

	st, err := store.Open(h.d.cfg.DB)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	events, _, err := st.EventsPage(ctx, "", store.Page{})
	if err != nil {
		t.Fatal(err)
	}
	slices.Reverse(events)
	streams := map[string][]store.Event{}
	for _, e := range events {
		stream := store.WatchStream(e.WatchID)
		if e.WatchID == "" {
			stream = store.RouteStream(e.Route, e.Subject)
		}
		streams[stream] = append(streams[stream], e)
	}
	final := map[string]string{} // by watch
	for stream, evs := range streams {
		var last transition.Transition
		noisy := 0
		for i, e := range evs {
			var tr transition.Transition
			if err := transition.Decode(e.Transition, &tr); err != nil {
				t.Fatal(err)
			}
			// Only a silent noisy change may separate two wakes' states.
			if before, ok := tr.Before["v"]; ok && i > 0 && before != last.State["v"] {
				t.Errorf("%s: event %d changed v from %v, but the wake before it left %v", stream, e.ID, before, last.State["v"])
			}
			switch tr.Kind {
			case transition.Noisy:
				if noisy++; noisy > maxNoisy {
					t.Errorf("%s: event %d is noisy wake %d since the last substantive change", stream, e.ID, noisy)
				}
			case transition.Substantive:
				noisy = 0
			case transition.Expired:
				if tr.State["v"] != last.State["v"] && i > 0 {
					t.Errorf("%s: expired with %v, last wake left %v", stream, tr.State["v"], last.State["v"])
				}
			}
			if tr.Completed || tr.Kind == transition.Expired {
				final[e.WatchID] = map[bool]string{true: store.Completed, false: store.Expired}[tr.Completed]
				if i != len(evs)-1 {
					t.Errorf("%s: %d wakes follow its final event %d", stream, len(evs)-1-i, e.ID)
				}
			}
			last = tr
		}
	}
	// Every delivery sets a value of its own, so each is exactly one wake.
	for s := range subjects {
		if got := len(streams[store.RouteStream("alerts", fmt.Sprintf("alert-%d", s))]); got != perSubject {
			t.Errorf("alert-%d has %d events, want one for each of its %d deliveries", s, got, perSubject)
		}
	}
	for group, ids := range byGroup {
		for _, id := range ids {
			w, err := st.Watch(ctx, id)
			switch {
			case group == "cancelled":
				if err != store.ErrNotFound || final[id] != "" {
					t.Errorf("cancelled watch %s: err %v, final wake %q", id, err, final[id])
				}
			case err != nil || w.Status != final[id] || group == "completed" && w.Status != store.Completed:
				t.Errorf("%s watch %s is %q (err %v), its final wake says %q", group, id, w.Status, err, final[id])
			}
		}
	}
	h.d.mu.Lock()
	if len(h.d.pollers) != 0 {
		t.Errorf("%d pollers left for no active watch", len(h.d.pollers))
	}
	h.d.mu.Unlock()

	rows, _, err := st.OutboxPage(ctx, "", store.Page{})
	if err != nil {
		t.Fatal(err)
	}
	queued := map[string][]int64{}
	for _, r := range rows {
		if r.Status != store.Delivered {
			t.Errorf("row %d is %s", r.ID, r.Status)
		}
		queued[r.Target] = append(queued[r.Target], r.EventID)
	}
	for name, rec := range map[string]*wakeRecorder{"fifo": fifo, "coalesced": coalesced} {
		var got []int64
		newest := map[string]int64{}
		for _, env := range rec.got() {
			var ids []int64
			for _, e := range env.Coalesced {
				ids = append(ids, e.EventID)
			}
			ids = append(ids, env.EventID)
			stream := env.WatchID + "|" + env.Route + "|" + env.Subject
			for _, id := range ids {
				if id <= newest[stream] {
					t.Errorf("%s got event %d of %s after event %d", name, id, stream, newest[stream])
				}
				newest[stream] = id
			}
			got = append(got, ids...)
		}
		slices.Sort(got)
		slices.Sort(queued[name])
		if !slices.Equal(got, queued[name]) {
			t.Errorf("%s took events %v, the outbox queued %v", name, got, queued[name])
		}
	}
	t.Logf("%d events over %d streams, %d outbox rows, %d polls", len(events), len(streams), len(rows), polls.Load())
}
