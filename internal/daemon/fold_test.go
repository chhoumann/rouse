package daemon

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/chhoumann/rouse/internal/api"
	"github.com/chhoumann/rouse/internal/store"
	"github.com/chhoumann/rouse/internal/target"
)

// stepped is a daemon whose loops run only when the test says so. It takes each
// poll itself and has the outbox drained, so every interleaving below is exact.
type stepped struct {
	t     *testing.T
	d     *Daemon
	cfg   Config
	clock time.Time
	src   *httptest.Server
	gets  int           // requests the source got
	poll  func() string // the source's answer, called while the poll is in flight; "" is a rate limit
	got   []string      // states the route delivered, in order
	spans syncBuffer
	heads []string // the traceparent of each delivery, in order
}

func newStepped(t *testing.T, policy api.PolicySpec) *stepped {
	s := &stepped{t: t, clock: time.Date(2026, 6, 1, 12, 0, 0, 200_000, time.UTC), poll: func() string { return "open" }}
	s.src = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.gets++
		state := s.poll()
		if state == "" {
			w.Header().Set("Retry-After", "3600")
			w.WriteHeader(http.StatusTooManyRequests)
			return
		}
		fmt.Fprintf(w, `{"s":%q}`, state)
	}))
	t.Cleanup(s.src.Close)
	bot := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.heads = append(s.heads, r.Header.Get("traceparent"))
		var env target.Envelope
		body, _ := io.ReadAll(r.Body)
		if err := json.Unmarshal(body, &env); err != nil {
			t.Error(err)
		}
		if env.Route != "" {
			s.got = append(s.got, fmt.Sprint(env.State["s"]))
		}
	}))
	t.Cleanup(bot.Close)
	rc := RouteConfig{Name: "hooks", Targets: []string{"bot"}, Fold: true, Policy: policy}
	rc.Auth.Type, rc.Subject, rc.Fields = "none", "{{.subject}}", map[string]string{"s": "s"}
	s.cfg = Config{
		DB:      filepath.Join(t.TempDir(), "rouse.db"),
		Targets: map[string]target.Config{"bot": {Type: "webhook", URL: bot.URL, DeliveryConfig: target.DeliveryConfig{Concurrency: 1}}},
		Routes:  []RouteConfig{rc},
	}
	s.open()
	t.Cleanup(func() { s.d.Close() })
	return s
}

func (s *stepped) open() {
	s.t.Helper()
	opts := quiet()
	opts.Now = func() time.Time { return s.clock }
	opts.Spans = &s.spans
	d, err := New(s.cfg, opts)
	if err != nil {
		s.t.Fatal(err)
	}
	s.d = d
}

func (s *stepped) request(method, path, body string, want int) []byte {
	s.t.Helper()
	return s.traced("", method, path, body, want)
}

func (s *stepped) traced(traceparent, method, path, body string, want int) []byte {
	s.t.Helper()
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	if traceparent != "" {
		req.Header.Set("traceparent", traceparent)
	}
	rec := httptest.NewRecorder()
	s.d.handler(false).ServeHTTP(rec, req)
	if rec.Code != want {
		s.t.Fatalf("%s %s = %d %s, want %d", method, path, rec.Code, rec.Body, want)
	}
	return rec.Body.Bytes()
}

func (s *stepped) watch(extra string) api.Watch {
	s.t.Helper()
	var w api.Watch
	body := fmt.Sprintf(`{"kind":"http.json","ref":%q,"target":"bot","fields":{"s":"s"},"interval":"2h"%s}`, s.src.URL, extra)
	if err := json.Unmarshal(s.request("POST", "/api/v1/watches", body, http.StatusCreated), &w); err != nil {
		s.t.Fatal(err)
	}
	return w
}

func (s *stepped) hook(w api.Watch, state string) {
	s.t.Helper()
	s.request("POST", "/hooks/hooks", fmt.Sprintf(`{"subject":%q,"s":%q}`, w.Subject, state), http.StatusAccepted)
}

// claim claims the one due watch.
func (s *stepped) claim() store.Watch {
	s.t.Helper()
	due, err := s.d.store.ClaimDuePolls(context.Background(), s.clock)
	if err != nil || len(due) != 1 {
		s.t.Fatalf("claimed %d polls (err %v), want 1", len(due), err)
	}
	return due[0]
}

// run polls a claimed watch to the end.
func (s *stepped) run(claimed store.Watch) {
	s.d.startPoll(context.Background(), claimed)
	s.d.polls.Wait()
}

func (s *stepped) runPoll() {
	s.t.Helper()
	s.run(s.claim())
}

func (s *stepped) unwatch(w api.Watch) {
	s.t.Helper()
	s.request("DELETE", "/api/v1/watches/"+w.ID, "", http.StatusNoContent)
}

// deliverAll runs the outbox until every wake is delivered.
func (s *stepped) deliverAll() {
	s.t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); s.d.outbox.Run(ctx) }()
	defer func() { cancel(); <-done }()
	eventually(s.t, "every wake to be delivered", func() bool {
		c, err := s.d.store.Counts(context.Background())
		if err != nil {
			s.t.Fatal(err)
		}
		return c.Outbox[store.Pending]+c.Outbox[store.Delivering] == 0
	})
}

func (s *stepped) wantRoute(want ...string) {
	s.t.Helper()
	s.deliverAll()
	if !slices.Equal(s.got, want) {
		s.t.Fatalf("the route delivered %q, want %q", s.got, want)
	}
}

// A poll reports only what came before it, however close behind a delivery is.
func TestFoldDuringTheCompletingPollIsKept(t *testing.T) {
	t.Parallel()
	for _, after := range []time.Duration{500 * time.Microsecond, time.Millisecond} {
		t.Run(after.String(), func(t *testing.T) {
			s := newStepped(t, api.PolicySpec{})
			w := s.watch(`,"policy":{"auto_complete":{"s":{"in":["done"]}}}`)
			s.clock = s.clock.Add(2 * time.Hour)
			s.poll = func() string {
				s.clock = s.clock.Add(after)
				s.hook(w, "reopened")
				return "done"
			}
			s.runPoll()
			s.wantRoute("reopened")
		})
	}
}

// Past the deadline but before the watch is swept, a new delivery goes to the
// route. The one folded before it goes first.
func TestFoldsFallBackInOrder(t *testing.T) {
	t.Parallel()
	s := newStepped(t, api.PolicySpec{})
	w := s.watch(`,"ttl":"1h"`)
	s.hook(w, "one")
	s.clock = s.clock.Add(time.Hour)
	s.hook(w, "two")
	s.wantRoute("one", "two")
	s.d.expireDueWatches(context.Background())
	s.wantRoute("one", "two")
}

// Deliveries the watch reported cost the route none of its noisy wakes.
func TestReportedFoldsSpendNoNoisyWakes(t *testing.T) {
	t.Parallel()
	for name, max := range map[string]int{"budget": 1, "cooldown": 5} {
		t.Run(name, func(t *testing.T) {
			policy := api.PolicySpec{Noisy: []string{"s"}, MaxNoisyWakes: &max}
			if name == "cooldown" {
				policy.Cooldown = "1h"
			}
			s := newStepped(t, policy)
			w := s.watch("")
			s.unwatch(w)
			s.hook(w, "0")
			s.wantRoute("0")

			w = s.watch("")
			s.hook(w, "1")
			s.runPoll()
			s.unwatch(w)
			s.hook(w, "2")
			s.wantRoute("0", "2")
		})
	}
}

// The one that falls back pays, as if it had never waited.
func TestFoldThatFallsBackSpendsANoisyWake(t *testing.T) {
	t.Parallel()
	one := 1
	s := newStepped(t, api.PolicySpec{Noisy: []string{"s"}, MaxNoisyWakes: &one})
	w := s.watch("")
	s.poll = func() string { s.poll = func() string { return "open" }; s.hook(w, "2"); s.hook(w, "3"); return "open" }
	s.hook(w, "0")
	s.hook(w, "1")
	s.runPoll() // Reports 0 and 1, but not 2 and 3.
	s.unwatch(w)
	s.hook(w, "4")
	s.hook(w, "5")
	s.wantRoute("2", "3")
}

// A watch added after a delivery starts from the changed state, so it has
// nothing to report. The delivery is still the first watch's.
func TestFoldIsNotLeftToAReplacementWatch(t *testing.T) {
	t.Parallel()
	s := newStepped(t, api.PolicySpec{})
	first := s.watch("")
	s.hook(first, "merged")
	s.poll = func() string { return "merged" }
	s.watch("")
	s.unwatch(first)
	s.clock = s.clock.Add(2 * time.Hour)
	s.runPoll()
	s.wantRoute("merged")
}

// Deliveries that waited when the route stopped folding go before new ones.
func TestTurningFoldOffKeepsDeliveriesInOrder(t *testing.T) {
	t.Parallel()
	s := newStepped(t, api.PolicySpec{})
	w := s.watch("")
	s.hook(w, "one")
	s.d.Close()
	s.cfg.Routes[0].Fold = false
	s.open()
	s.hook(w, "two")
	s.unwatch(w)
	s.wantRoute("one", "two")
}

// The loop can claim a watch again during its poll, and get to that claim only
// after the poll has ended and the watch may no longer poll.
func TestStaleClaimSendsNoRequest(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		answer string
		after  func(s *stepped, w api.Watch)
		held   bool
	}{
		"rate limited": {answer: "", held: true},
		"completed":    {answer: "done"},
		"unwatched":    {answer: "open", after: (*stepped).unwatch},
	} {
		t.Run(name, func(t *testing.T) {
			s := newStepped(t, api.PolicySpec{})
			w := s.watch(`,"policy":{"auto_complete":{"s":{"in":["done"]}}}`)
			s.clock = s.clock.Add(2 * time.Hour)
			var stale store.Watch
			s.poll = func() string {
				s.hook(w, "new")
				stale = s.claim()
				return tc.answer
			}
			s.runPoll()
			if tc.after != nil {
				tc.after(s, w)
			}
			s.poll = func() string { return "open" }
			gets, until := s.gets, s.clock.Add(time.Hour).Truncate(time.Millisecond)
			s.run(stale)
			if s.gets != gets {
				t.Errorf("the stale claim sent %d requests, want 0", s.gets-gets)
			}
			if got, err := s.d.store.Watch(context.Background(), w.ID); tc.held && (err != nil || !got.HoldUntil.Equal(until)) {
				t.Errorf("held until %v (err %v), want %v", got.HoldUntil, err, until)
			}
			if !tc.held && s.d.pollers[w.ID] != nil {
				t.Error("the stale claim left a poller behind")
			}
		})
	}
}
