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
	"github.com/chhoumann/rouse/internal/target"
)

// stepped is a daemon whose loops never run. The test takes each poll and
// delivery itself, so every interleaving below is exact.
type stepped struct {
	t     *testing.T
	d     *Daemon
	clock time.Time
	src   *httptest.Server
	poll  func() string // the source's answer, called while the poll is in flight
	got   []string      // states the route delivered, in order
}

func newStepped(t *testing.T, policy api.PolicySpec) *stepped {
	s := &stepped{t: t, clock: time.Date(2026, 6, 1, 12, 0, 0, 200_000, time.UTC), poll: func() string { return "open" }}
	s.src = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { fmt.Fprintf(w, `{"s":%q}`, s.poll()) }))
	t.Cleanup(s.src.Close)
	bot := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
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
	opts := quiet()
	opts.Now = func() time.Time { return s.clock }
	var err error
	s.d, err = New(Config{
		DB:      filepath.Join(t.TempDir(), "rouse.db"),
		Targets: map[string]target.Config{"bot": {Type: "webhook", URL: bot.URL}},
		Routes:  []RouteConfig{rc},
	}, opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.d.Close() })
	return s
}

func (s *stepped) request(method, path, body string, want int) []byte {
	s.t.Helper()
	rec := httptest.NewRecorder()
	s.d.handler(false).ServeHTTP(rec, httptest.NewRequest(method, path, strings.NewReader(body)))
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

// runPoll claims the one due watch and polls it to the end.
func (s *stepped) runPoll() {
	s.t.Helper()
	due, err := s.d.store.ClaimDuePolls(context.Background(), s.clock)
	if err != nil || len(due) != 1 {
		s.t.Fatalf("claimed %d polls (err %v), want 1", len(due), err)
	}
	s.d.polls.Add(1)
	s.d.poll(context.Background(), due[0], &poller{})
}

func (s *stepped) wantRoute(want ...string) {
	s.t.Helper()
	for {
		more, err := s.d.outbox.DeliverOne(context.Background(), "bot")
		if err != nil {
			s.t.Fatal(err)
		}
		if !more {
			break
		}
	}
	if !slices.Equal(s.got, want) {
		s.t.Fatalf("the route delivered %q, want %q", s.got, want)
	}
}

// A poll reports only what came before it, however close behind a delivery is.
func TestFoldDuringTheCompletingPollIsKept(t *testing.T) {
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
	for name, max := range map[string]int{"budget": 1, "cooldown": 5} {
		t.Run(name, func(t *testing.T) {
			policy := api.PolicySpec{Noisy: []string{"s"}, MaxNoisyWakes: &max}
			if name == "cooldown" {
				policy.Cooldown = "1h"
			}
			s := newStepped(t, policy)
			w := s.watch("")
			s.request("DELETE", "/api/v1/watches/"+w.ID, "", http.StatusNoContent)
			s.hook(w, "0")
			s.wantRoute("0")

			w = s.watch("")
			s.hook(w, "1")
			s.runPoll()
			s.request("DELETE", "/api/v1/watches/"+w.ID, "", http.StatusNoContent)
			s.hook(w, "2")
			s.wantRoute("0", "2")
		})
	}
}

// The one that falls back pays, as if it had never waited.
func TestFoldThatFallsBackSpendsANoisyWake(t *testing.T) {
	one := 1
	s := newStepped(t, api.PolicySpec{Noisy: []string{"s"}, MaxNoisyWakes: &one})
	w := s.watch("")
	s.poll = func() string { s.poll = func() string { return "open" }; s.hook(w, "2"); s.hook(w, "3"); return "open" }
	s.hook(w, "0")
	s.hook(w, "1")
	s.runPoll() // Reports 0 and 1, but not 2 and 3.
	s.request("DELETE", "/api/v1/watches/"+w.ID, "", http.StatusNoContent)
	s.hook(w, "4")
	s.hook(w, "5")
	s.wantRoute("2", "3")
}
