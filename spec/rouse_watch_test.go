package spec_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/chhoumann/rouse/internal/outbox"
	"github.com/chhoumann/rouse/internal/store"
	"github.com/chhoumann/rouse/internal/target"
	"github.com/chhoumann/rouse/internal/transition"
)

// Random lives of one watch. Polls and deliveries stay in flight while the
// watch expires, is unwatched, or the daemon stops, and every step the store
// commits must be one RouseWatch allows.
func TestSpockRandomWatchLives(t *testing.T) {
	spock(t) // Skips without the binary.
	t.Parallel()
	models := []string{"coalesce", "fifo"}
	const seeds = 8
	walks := make([][seeds]*watchTrace, len(models))
	t.Run("walks", func(t *testing.T) {
		for i, model := range models {
			for seed := range seeds {
				t.Run(fmt.Sprintf("%s/%d", model, seed), func(t *testing.T) {
					t.Parallel()
					r := newWatchTrace(t, model == "coalesce")
					walks[i][seed] = r
					r.walk(rand.New(rand.NewPCG(uint64(seed), 2)), 200)
					checkTrace(t, spec{file: "RouseWatch.spock", model: model}, r.lines, 0)
				})
			}
		}
	})
	// The walks are only evidence for the actions they take.
	for i, model := range models {
		taken := map[string]int{}
		for _, r := range walks[i] {
			for _, l := range r.lines {
				taken[l.Action]++
				if l.Action == "answer" {
					taken[l.Args[0].(string)]++
				}
			}
		}
		t.Logf("%s walks took %v", model, taken)
		for _, want := range []string{"fetch", "commit", "deadline", "expire", "unwatch", "cancel_ref", "elapse", "claim", "accepted", "refused", "rejected", "gone", "lost", "record", "shutdown", "crash", "retry"} {
			if taken[want] == 0 {
				t.Errorf("no %s walk took %s", model, want)
			}
		}
	}
}

func TestSpockPollLandsAfterDeadline(t *testing.T) {
	spock(t) // Skips without the binary.
	t.Parallel()
	watch := spec{file: "RouseWatch.spock", model: "fifo"}
	r := newWatchTrace(t, false)
	r.fetch("ok", 0)
	r.commit()
	r.clock.Add(int64(time.Second)) // Past the poll interval.
	r.fetch("ok", 2)
	r.deadline()
	r.commit() // Completing now would race the expiry.
	late := len(r.lines) - 1
	r.expire()
	r.claimByWorker()
	r.cancelRef() // Leaves an expired watch alone.
	r.answer("accepted")
	r.unwatch()
	var took []string
	for _, l := range r.lines {
		took = append(took, l.Action)
	}
	if want := strings.Fields("init fetch commit fetch deadline commit expire claim cancel_ref answer record unwatch"); !slices.Equal(took, want) {
		t.Fatalf("took %v, want %v", took, want)
	}
	checkTrace(t, watch, r.lines, 0)

	tamper := func(name string, i int, change func(state map[string]any)) {
		t.Run(name, func(t *testing.T) {
			lines := slices.Clone(r.lines)
			state := map[string]any{}
			for k, v := range lines[i].State {
				state[k] = v
			}
			change(state)
			lines[i].State = state
			checkTrace(t, watch, lines, i+1)
		})
	}
	tamper("rejectLateCompletion", late, func(s map[string]any) { s["status"], s["snap"] = "completed", 2 })
	tamper("rejectSilentExpiry", late+1, func(s map[string]any) { s["log"], s["outbox"], s["accepted"] = []any{}, []any{}, []any{} })
	tamper("rejectAnsweredRowLeftInFlight", len(r.lines)-2, func(s map[string]any) {
		s["outbox"] = []map[string]any{{"status": store.Delivering, "attempts": 1, "waiting": false}}
	})
}

// An operator retries a dead wake while a later one waits, with a third behind
// it. The claim takes the first alone, and the other two once they are due.
func TestSpockRetryLeavesAWaitingWake(t *testing.T) {
	spock(t) // Skips without the binary.
	t.Parallel()
	watch := spec{file: "RouseWatch.spock", model: "coalesce", consts: map[string]string{"VALS": "{0, 1, 2, 3}"}}
	r := newWatchTrace(t, true)
	change := func(v int) {
		r.tick(time.Millisecond) // Past the poll interval.
		r.fetch("ok", v)
		r.commit()
	}
	deliver := func(outcome string) {
		r.claimByWorker()
		r.answer(outcome)
	}
	change(0) // The baseline.
	change(1)
	deliver("rejected")
	change(3)
	deliver("refused")
	change(0)
	must(t, r.store.Retry(t.Context(), r.rows()[0].ID, r.now()))
	r.step("retry", 0)
	early := len(r.lines)
	deliver("accepted")
	r.tick(watchBackoff)
	deliver("accepted")
	checkTrace(t, watch, r.lines, 0)
	var took []string
	for _, l := range r.lines[early-1:] {
		took = append(took, l.Action)
	}
	if want := strings.Fields("retry claim answer record elapse claim answer record"); !slices.Equal(took, want) {
		t.Fatalf("took %v, want %v", took, want)
	}

	t.Run("rejectEarlyClaim", func(t *testing.T) {
		lines := slices.Clone(r.lines)
		state := maps.Clone(lines[early].State)
		state["outbox"] = []map[string]any{
			{"status": store.Delivering, "attempts": 1, "waiting": false},
			{"status": store.Delivering, "attempts": 2, "waiting": false},
			{"status": store.Delivering, "attempts": 1, "waiting": false},
		}
		lines[early].State = state
		checkTrace(t, watch, lines, early+1)
	})
}

// A recipient that is gone ends the watch in the step that drops its wake. One
// that an operator tries again is dropped again, with no watch left to end.
func TestSpockGoneRecipientEndsTheWatch(t *testing.T) {
	spock(t) // Skips without the binary.
	t.Parallel()
	watch := spec{file: "RouseWatch.spock", model: "fifo"}
	r := newWatchTrace(t, false)
	drop := func() {
		r.claimByHand()
		r.answer("gone")
		r.recordByHand()
	}
	r.fetch("permanent", -1)
	r.commit()
	drop()
	dropped := len(r.lines) - 1
	must(t, r.store.Retry(t.Context(), r.rows()[0].ID, r.now()))
	r.step("retry", 0)
	drop()
	checkTrace(t, watch, r.lines, 0)

	for name, change := range map[string]map[string]any{
		"rejectWatchLeftActive": {"status": store.Active, "failures": 1, "woken": true},
		"rejectDeadRow":         {"outbox": []map[string]any{{"status": store.Dead, "attempts": 1, "waiting": false}}},
	} {
		t.Run(name, func(t *testing.T) {
			lines := slices.Clone(r.lines)
			lines[dropped].State = maps.Clone(lines[dropped].State)
			maps.Copy(lines[dropped].State, change)
			checkTrace(t, watch, lines, dropped+1)
		})
	}
}

const (
	watchThreshold   = 2 // THRESHOLD
	watchMaxAttempts = 2 // MAX_ATTEMPTS
	watchBackoff     = 4 * time.Second
)

type watchTrace struct {
	t        *testing.T
	path     string
	db       *sql.DB
	store    *store.Store
	coalesce bool
	policy   transition.Policy
	clock    atomic.Int64
	expires  time.Time
	worker   *outbox.Worker
	target   *httptest.Server
	arrived  chan target.Envelope
	verdict  chan int
	gone     chan struct{} // the target saw its request cancelled
	accepted map[int64]int // by event, as the target counts them

	poll     *watchPoll
	byHand   *store.Claim // a claim the test holds, so that a crash can strike it
	answered string
	inFlight *delivery // a claim the real worker holds
	lines    []line
}

type watchPoll struct {
	answer string
	obs    int
}

type delivery struct {
	events []int64
	cancel context.CancelFunc
	done   chan error
}

func newWatchTrace(t *testing.T, coalesce bool) *watchTrace {
	r := &watchTrace{
		t: t, path: filepath.Join(t.TempDir(), "rouse.db"), coalesce: coalesce,
		arrived: make(chan target.Envelope), verdict: make(chan int), gone: make(chan struct{}, 1), accepted: map[int64]int{},
	}
	r.clock.Store(time.Unix(1000, 0).UnixNano())
	r.expires = r.now().Add(1000 * time.Hour)
	var err error
	r.policy, err = transition.Compile(transition.PolicyConfig{AutoComplete: transition.Match{"v": {In: []string{"2"}}}})
	must(t, err)
	r.target = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		var env target.Envelope
		if err := json.NewDecoder(req.Body).Decode(&env); err != nil {
			t.Error(err)
		}
		r.arrived <- env
		select {
		case code := <-r.verdict:
			w.WriteHeader(code)
		case <-req.Context().Done():
			r.gone <- struct{}{}
		}
	}))
	t.Cleanup(r.target.Close)
	r.open()
	t.Cleanup(func() { r.store.Close() })
	r.db, err = sql.Open("sqlite", r.path)
	must(t, err)
	t.Cleanup(func() { r.db.Close() })
	_, _, err = r.store.InsertWatchWithBaseline(t.Context(), store.Watch{
		ID: "w", Subject: "subject", Ref: "job", Spec: json.RawMessage(`{}`), Origin: store.OriginAPI,
		Interval: time.Millisecond, ExpiresAt: r.expires, NextPollAt: r.now(), CreatedAt: r.now(),
	}, r.now(), nil)
	must(t, err)
	r.step("init")
	return r
}

func (r *watchTrace) now() time.Time { return time.Unix(0, r.clock.Load()).UTC() }

func (r *watchTrace) open() {
	var err error
	r.store, err = store.Open(r.path)
	must(r.t, err)
	r.store.SetNow(r.now)
	dest, err := target.New("bot", target.Config{Type: "webhook", URL: r.target.URL, Coalesce: r.coalesce, DeliveryConfig: target.DeliveryConfig{MaxAttempts: watchMaxAttempts}})
	must(r.t, err)
	r.worker = &outbox.Worker{
		Store: r.store, Targets: map[string]*target.Target{"bot": dest}, Now: r.now, Log: slog.New(slog.DiscardHandler),
		BackoffBase: watchBackoff, BackoffMax: watchBackoff,
	}
}

// tick moves the clock, and logs a step if that lets waiting rows come due.
func (r *watchTrace) tick(d time.Duration) {
	waiting := func() (n int) {
		for _, row := range r.rows() {
			if r.waits(row) {
				n++
			}
		}
		return n
	}
	before := waiting()
	r.clock.Add(int64(d))
	if waiting() != before {
		r.step("elapse")
	}
}

func (r *watchTrace) waits(row store.OutboxRow) bool {
	return row.Status == store.Pending && row.NextAttemptAt.After(r.now())
}

func (r *watchTrace) walk(rng *rand.Rand, ops int) {
	for i := range ops {
		r.tick(time.Second) // Past every poll interval, and part of a backoff.
		switch op := rng.IntN(100); {
		case op < 20:
			switch rng.IntN(8) {
			case 0:
				r.fetch("permanent", -1)
			case 1, 2:
				r.fetch("transient", -1)
			case 3:
				r.fetch("ok", rng.IntN(3))
			default:
				r.fetch("ok", rng.IntN(2))
			}
		case op < 40:
			r.commit()
		case op < 55:
			if rng.IntN(2) == 0 {
				r.claimByWorker()
			} else {
				r.claimByHand()
			}
		case op < 75:
			outcomes := []string{"accepted", "accepted", "refused", "refused", "rejected", "lost"}
			if r.byHand != nil && i >= ops/2 { // The worker's webhook cannot say it, and it ends the watch.
				outcomes = append(outcomes, "gone")
			}
			r.answer(outcomes[rng.IntN(len(outcomes))])
		case op < 83:
			r.recordByHand()
		case op < 87:
			r.shutdown()
		case op < 91:
			r.crash()
		case op < 95:
			r.retry(rng)
		case op < 97:
			r.expire()
		case i < ops/2: // Retire the watch late enough to have a life.
		case op == 97:
			r.deadline()
		case op == 98:
			r.cancelRef()
		default:
			r.unwatch()
		}
	}
	r.answer("accepted") // Let the worker go.
}

func (r *watchTrace) fetch(answer string, obs int) {
	if r.poll != nil {
		return
	}
	due, err := r.store.ClaimDuePolls(r.t.Context(), r.now())
	must(r.t, err)
	if len(due) == 0 {
		return
	}
	r.poll = &watchPoll{answer, obs}
	r.step("fetch", answer, obs)
}

func (r *watchTrace) commit() {
	p := r.poll
	if p == nil {
		return
	}
	r.poll = nil
	if p.answer == "ok" {
		_, err := r.store.Apply(r.t.Context(), r.now(), store.Batch{Poll: "w", Updates: []store.Update{{
			Stream: store.WatchStream("w"), Subject: "subject", WatchID: "w", Targets: []string{"bot"},
			Eval: func(prev transition.Snapshot) (transition.Snapshot, *transition.Transition, error) {
				return transition.Evaluate(prev, transition.Observation{"v": p.obs}, r.policy, r.now())
			},
		}}})
		must(r.t, err)
	} else {
		_, err := r.store.RecordPollFailure(r.t.Context(), store.PollFailure{
			WatchID: "w", Subject: "subject", Started: r.now(), ErrMsg: "down", Permanent: p.answer == "permanent",
			Threshold: watchThreshold, Targets: []string{"bot"},
		})
		must(r.t, err)
	}
	r.step("commit")
}

func (r *watchTrace) deadline() {
	if !r.now().Before(r.expires) {
		return
	}
	r.tick(r.expires.Add(-time.Second).Sub(r.now())) // Rows come due before the deadline, not with it.
	r.clock.Store(r.expires.UnixNano())
	r.step("deadline")
}

func (r *watchTrace) expire() {
	expired, err := r.store.ExpireWatches(r.t.Context(), func(store.Watch) (store.ExpireResolution, error) {
		return store.ExpireResolution{Targets: []string{"bot"}}, nil
	})
	must(r.t, err)
	if len(expired) > 0 {
		r.step("expire")
	}
}

func (r *watchTrace) unwatch() {
	err := r.store.DeleteWatch(r.t.Context(), "w")
	if errors.Is(err, store.ErrNotFound) {
		return
	}
	must(r.t, err)
	r.step("unwatch")
}

func (r *watchTrace) cancelRef() {
	_, err := r.store.DeleteWatchesByRef(r.t.Context(), "job")
	must(r.t, err)
	r.step("cancel_ref")
}

func (r *watchTrace) claimByWorker() {
	if r.byHand != nil || r.inFlight != nil {
		return
	}
	ctx, cancel := context.WithCancel(r.t.Context())
	d := &delivery{cancel: cancel, done: make(chan error, 1)}
	go func() {
		_, err := r.worker.DeliverOne(ctx, "bot")
		d.done <- err
	}()
	select {
	case env := <-r.arrived:
		for _, e := range env.Coalesced {
			d.events = append(d.events, e.EventID)
		}
		d.events = append(d.events, env.EventID)
		r.inFlight = d
		r.step("claim")
	case err := <-d.done: // Nothing was pending.
		cancel()
		must(r.t, err)
	}
}

func (r *watchTrace) claimByHand() {
	if r.byHand != nil || r.inFlight != nil {
		return
	}
	c, err := r.store.Claim(r.t.Context(), "bot", r.now(), r.coalesce)
	must(r.t, err)
	if c != nil {
		r.byHand, r.answered = c, ""
		r.step("claim")
	}
}

func (r *watchTrace) answer(outcome string) {
	take := func(events []int64) {
		if outcome == "accepted" || outcome == "lost" {
			for _, id := range events {
				r.accepted[id]++
			}
		}
		r.step("answer", outcome)
	}
	switch {
	case r.byHand != nil && r.answered == "":
		r.answered = outcome
		var events []int64
		for _, row := range r.byHand.Rows {
			events = append(events, row.EventID)
		}
		take(events)
	case r.inFlight != nil:
		take(r.inFlight.events)
		// A lost answer is a gateway that fails after the target took the wake.
		code := map[string]int{"accepted": http.StatusOK, "refused": http.StatusServiceUnavailable, "rejected": http.StatusGone, "lost": http.StatusBadGateway}[outcome]
		r.verdict <- code
		must(r.t, <-r.inFlight.done)
		r.inFlight.cancel()
		r.inFlight = nil
		r.step("record")
	}
}

func (r *watchTrace) recordByHand() {
	if r.byHand == nil || r.answered == "" {
		return
	}
	switch r.answered {
	case "accepted":
		must(r.t, r.store.Delivered(r.t.Context(), r.byHand, r.now()))
	case "rejected":
		must(r.t, r.store.Failed(r.t.Context(), r.byHand, r.now(), 0, time.Time{}, "rejected"))
	case "gone":
		dropped, _, err := r.store.Drop(r.t.Context(), r.byHand, func(store.Watch) bool { return true }, "gone")
		must(r.t, err)
		if !dropped {
			r.t.Fatal("the wake of a recipient that is gone was not dropped")
		}
	default:
		must(r.t, r.store.Failed(r.t.Context(), r.byHand, r.now().Add(watchBackoff), watchMaxAttempts, time.Time{}, "refused"))
	}
	r.byHand = nil
	r.step("record")
}

// shutdown cancels the worker mid-request, as Serve does.
func (r *watchTrace) shutdown() {
	if r.inFlight == nil {
		return
	}
	r.inFlight.cancel()
	must(r.t, <-r.inFlight.done)
	<-r.gone // Until then the target could take the next delivery's verdict.
	r.inFlight = nil
	r.restart()
	r.step("shutdown")
}

func (r *watchTrace) crash() {
	if r.inFlight != nil || r.byHand == nil && r.poll == nil {
		return
	}
	r.byHand = nil
	r.restart()
	r.step("crash")
}

func (r *watchTrace) restart() {
	r.poll = nil
	must(r.t, r.store.Close())
	r.open()
	must(r.t, r.store.ResetOrphanedDeliveries(r.t.Context(), r.now()))
}

func (r *watchTrace) retry(rng *rand.Rand) {
	rows := r.rows()
	if len(rows) == 0 {
		return
	}
	i := rng.IntN(len(rows))
	err := r.store.Retry(r.t.Context(), rows[i].ID, r.now())
	if errors.Is(err, store.ErrNotFound) {
		return
	}
	must(r.t, err)
	r.step("retry", i)
}

func (r *watchTrace) rows() []store.OutboxRow {
	rows, _, err := r.store.OutboxPage(r.t.Context(), "", store.Page{})
	must(r.t, err)
	slices.Reverse(rows)
	return rows
}

// step logs what SQLite holds after action. Spock infers the poll and worker
// phases and the budgets of the exhaustive check.
func (r *watchTrace) step(action string, args ...any) {
	t := r.t
	state := map[string]any{"status": "deleted", "due": !r.now().Before(r.expires), "snap": -1, "failures": 0, "woken": false}
	var status string
	var failures, woken int
	switch err := r.db.QueryRow(`SELECT status, consecutive_failures, error_woken FROM watches`).Scan(&status, &failures, &woken); {
	case errors.Is(err, sql.ErrNoRows):
	case err != nil:
		t.Fatal(err)
	default:
		state["status"], state["failures"], state["woken"] = status, failures, woken != 0
	}
	value := func(fields map[string]any) int {
		v, ok := fields["v"]
		if !ok {
			return -1
		}
		n, err := strconv.Atoi(fmt.Sprint(v))
		must(t, err)
		return n
	}
	var raw []byte
	if err := r.db.QueryRow(`SELECT state FROM snapshots`).Scan(&raw); err == nil {
		var snap transition.Snapshot
		must(t, transition.Decode(raw, &snap))
		state["snap"] = value(snap.Fields)
	} else if !errors.Is(err, sql.ErrNoRows) {
		t.Fatal(err)
	}
	events, _, err := r.store.EventsPage(t.Context(), "", store.Page{})
	must(t, err)
	slices.Reverse(events)
	log, accepted := []map[string]any{}, []int{}
	for _, e := range events {
		var tr transition.Transition
		must(t, transition.Decode(e.Transition, &tr))
		log = append(log, map[string]any{"kind": e.Kind, "st": value(tr.State)})
		accepted = append(accepted, r.accepted[e.ID])
	}
	outbox := []map[string]any{}
	for i, row := range r.rows() {
		if i >= len(events) || row.EventID != events[i].ID {
			t.Fatalf("outbox row %d is for event %d, out of step with the events", i, row.EventID)
		}
		outbox = append(outbox, map[string]any{"status": row.Status, "attempts": row.Attempts, "waiting": r.waits(row)})
	}
	state["log"], state["accepted"], state["outbox"] = log, accepted, outbox
	r.lines = append(r.lines, line{action, args, state})
}
