//go:build spock

package spec_test

import (
	"bytes"
	"database/sql"
	"encoding/json"
	"errors"
	"log/slog"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/chhoumann/rouse/internal/outbox"
	"github.com/chhoumann/rouse/internal/store"
	"github.com/chhoumann/rouse/internal/target"
	"github.com/chhoumann/rouse/internal/transition"
)

func spock(t *testing.T, args ...string) *exec.Cmd {
	t.Helper()
	bin := os.Getenv("SPOCK_BIN")
	if bin == "" {
		bin = "spock"
	}
	return exec.CommandContext(t.Context(), bin, args...)
}

func TestSpockModel(t *testing.T) {
	out, err := spock(t, "check", "RouseCore.spock", "--exact", "--no-cache", "--json").CombinedOutput()
	t.Logf("spock check: %s", out)
	must(t, err)
	var result struct {
		Passed          bool
		Outcome         struct{ Kind string }
		Distinct, Depth int
		Unchecked       []any
	}
	must(t, json.Unmarshal(out, &result))
	// TLC on RouseCore.tla with RouseCore.cfg, including EventuallySettled.
	if !result.Passed || result.Outcome.Kind != "ok" || len(result.Unchecked) != 0 || result.Distinct != 1386514 || result.Depth != 22 {
		t.Fatal("expected all properties checked and TLC's 1386514 distinct states at depth 22")
	}
}

func TestSpockPollRestart(t *testing.T) {
	r := newTrace(t, observation(0, 0), "n", "2")
	_, _, err := r.store.InsertWatchWithBaseline(t.Context(), store.Watch{ID: "w", Subject: "subject", Spec: json.RawMessage(`{}`)}, r.now, nil)
	must(t, err)
	r.poll()
	r.poll()
	r.change(0, 1)
	r.poll()
	r.change(0, 2)
	r.poll() // Completion on a noisy field after the noisy budget is exhausted.

	claim := func(name string) []string {
		_, err := r.store.Claim(t.Context(), name, r.now, name == "t1")
		must(t, err)
		return r.step("claim", name)[name]
	}
	claim("t1")
	fifo := claim("t2")
	fifoLine := len(r.lines)
	must(t, r.store.Close())
	r.store, err = store.Open(r.path)
	must(t, err)
	must(t, r.store.ResetOrphanedDeliveries(t.Context(), r.now))
	r.step("restart")
	r.deliver("t1", store.Delivered)
	r.deliver("t2", store.Delivered)
	r.deliver("t2", store.Delivered)
	checkTrace(t, r.lines, 0)

	t.Run("rejectFIFOInversion", func(t *testing.T) {
		// Make t2 claim the newer wake while its head is still pending.
		fifo[0], fifo[1] = fifo[1], fifo[0]
		checkTrace(t, r.lines, fifoLine)
	})
}

func TestSpockWebhookRetry(t *testing.T) {
	r := newTrace(t, observation(0, 0), "s", "1")
	first := r.send("d1")
	r.receive(first)
	r.change(0, 1)
	r.receive(r.send(""))
	r.receive(first) // Duplicate must not roll the snapshot back.
	const ttl = 24 * time.Hour
	r.now = r.now.Add(ttl + time.Millisecond)
	_, err := r.store.PruneDeliveries(t.Context(), r.now.Add(-ttl))
	must(t, err)
	r.step("expire")
	r.receive(first) // Same ID is now evaluated again.
	r.deliver("t1", store.Pending)
	r.now = r.now.Add(outbox.DefaultBackoffBase)
	r.deliver("t1", store.Delivered)
	r.deliver("t2", store.Delivered)
	checkTrace(t, r.lines, 0)
}

func TestSpockWebhookCompletion(t *testing.T) {
	r := newTrace(t, observation(1, 0), "s", "1")
	r.receive(r.send("d1"))
	r.change(0, 0)
	r.receive(r.send("")) // The completed snapshot is final.
	r.deliver("t1", store.Delivered)
	r.deliver("t2", store.Dead)
	checkTrace(t, r.lines, 0)
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

type trace struct {
	t              *testing.T
	store          *store.Store
	path           string
	now            time.Time
	policy         transition.Policy
	world          transition.Observation
	evals, replays int
	lines          []line
}

type line struct {
	Action string         `json:"action"`
	Args   []any          `json:"args,omitempty"`
	State  map[string]any `json:"state"`
}

func observation(s, n int) transition.Observation {
	return transition.Observation{"s": s, "n": n}
}

func newTrace(t *testing.T, world transition.Observation, field, terminal string) *trace {
	r := &trace{t: t, path: filepath.Join(t.TempDir(), "rouse.db"), now: time.Unix(1, 0), world: world}
	var err error
	r.policy, err = transition.Compile(transition.PolicyConfig{
		Noisy: []string{"n"}, MaxNoisyWakes: 1,
		AutoComplete: transition.Match{field: {In: []string{terminal}}},
	})
	must(t, err)
	r.store, err = store.Open(r.path)
	must(t, err)
	t.Cleanup(func() { r.store.Close() })
	r.step("init")
	return r
}

func (r *trace) change(s, n int) {
	r.world = observation(s, n)
	r.step("change")
}

func (r *trace) poll() {
	must(r.t, r.apply(store.Batch{Poll: "w"}, r.world))
	r.step("poll", true)
}

type message struct {
	ID    string                 `json:"id"`
	State transition.Observation `json:"st"`
}

func (r *trace) send(id string) message {
	r.step("send", id)
	return message{id, r.world}
}

func (r *trace) receive(m message) {
	err := r.apply(store.Batch{Route: "hook", DeliveryID: m.ID}, m.State)
	if errors.Is(err, store.ErrDuplicate) {
		r.step("redeliver")
		return
	}
	must(r.t, err)
	r.step("receive", m, true)
}

func (r *trace) apply(b store.Batch, obs transition.Observation) error {
	stream := store.RouteStream(b.Route, "subject")
	if b.Poll != "" {
		stream = store.WatchStream(b.Poll)
	}
	b.Updates = []store.Update{{
		Stream: stream, Subject: "subject", WatchID: b.Poll, Route: b.Route, Targets: []string{"t1", "t2"},
		Eval: func(prev transition.Snapshot) (transition.Snapshot, *transition.Transition, error) {
			if b.DeliveryID != "" {
				r.evals++
			} else if b.Route != "" {
				r.replays++
			}
			return transition.Evaluate(prev, obs, r.policy, r.now)
		},
	}}
	_, err := r.store.Apply(r.t.Context(), r.now, b)
	return err
}

// Hold the HTTP response until we have observed the worker's committed claim.
func (r *trace) deliver(name, want string) {
	t := r.t
	arrived, release := make(chan struct{}), make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		close(arrived)
		<-release
		if want != store.Delivered {
			w.WriteHeader(http.StatusServiceUnavailable)
		}
	}))
	defer srv.Close()
	cfg := target.Config{Type: "webhook", URL: srv.URL, Coalesce: name == "t1"}
	if want == store.Dead {
		cfg.MaxAttempts = 1
	}
	dest, err := target.New(name, cfg)
	must(t, err)
	worker := outbox.Worker{
		Store: r.store, Targets: map[string]*target.Target{name: dest},
		Now: func() time.Time { return r.now }, Log: slog.New(slog.DiscardHandler),
	}
	done := make(chan error, 1)
	go func() {
		_, err := worker.DeliverOne(t.Context(), name)
		done <- err
	}()
	func() {
		defer close(release)
		select {
		case <-arrived:
			r.step("claim", name)
		case err := <-done:
			t.Fatalf("no request for %s: %v", name, err)
		}
	}()
	must(t, <-done)
	if want == store.Delivered {
		r.step("deliver", name)
	} else {
		r.step("fail", name, want)
	}
}

// Read the single stream back from SQLite. Spock infers the model-only history
// fields. Evaluation counts come from the callback inside the Apply transaction.
func (r *trace) step(action string, args ...any) map[string][]string {
	t := r.t
	db, err := sql.Open("sqlite", r.path)
	must(t, err)
	defer db.Close()
	var raw, seen []byte
	err = db.QueryRow("SELECT state FROM snapshots").Scan(&raw)
	var snap transition.Snapshot
	if errors.Is(err, sql.ErrNoRows) {
		snap.Fields = observation(0, 0) // Init's CHOOSE placeholder before the baseline.
	} else {
		must(t, err)
		must(t, transition.Decode(raw, &snap))
	}
	must(t, db.QueryRow("SELECT json_group_array(delivery_id) FROM seen_deliveries").Scan(&seen))
	events, err := r.store.Events(t.Context(), "", -1)
	must(t, err)
	slices.Reverse(events)
	log := []map[string]any{}
	for _, e := range events {
		var tr transition.Transition
		must(t, transition.Decode(e.Transition, &tr))
		// Before stores only changed fields. Carry unchanged fields back from State.
		prev := maps.Clone(tr.State)
		maps.Copy(prev, tr.Before)
		if tr.Kind == transition.Initial {
			prev = observation(0, 0)
		}
		log = append(log, map[string]any{"kind": tr.Kind, "prev": prev, "next": tr.State, "done": tr.Completed})
	}
	rows, err := r.store.Outbox(t.Context(), "", -1)
	must(t, err)
	slices.Reverse(rows)
	byTarget := map[string][]string{"t1": {}, "t2": {}}
	for _, row := range rows {
		i := len(byTarget[row.Target])
		if byTarget[row.Target] == nil || i >= len(events) || events[i].ID != row.EventID {
			t.Fatalf("outbox[%s][%d] references unexpected event %d", row.Target, i, row.EventID)
		}
		byTarget[row.Target] = append(byTarget[row.Target], row.Status)
	}
	state := map[string]any{
		"world":   r.world,
		"snap":    map[string]any{"has": snap.Fingerprint != "", "st": snap.Fields, "wakes": snap.NoisyWakes, "done": snap.Completed},
		"log":     log,
		"outbox":  [][2]any{{"t1", byTarget["t1"]}, {"t2", byTarget["t2"]}},
		"seen":    json.RawMessage(seen),
		"evals":   [][2]any{{"d1", r.evals}},
		"replays": r.replays,
	}
	r.lines = append(r.lines, line{action, args, state})
	return byTarget
}

func checkTrace(t *testing.T, lines []line, badLine int) {
	t.Helper()
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	for _, l := range lines {
		must(t, enc.Encode(l))
	}
	path := filepath.Join(t.TempDir(), "trace.jsonl")
	must(t, os.WriteFile(path, buf.Bytes(), 0600))
	cmd := spock(t, "trace", "RouseCore.spock", path, "--no-daemon", "--json")
	out, err := cmd.CombinedOutput()
	var report struct {
		Outcome struct {
			Kind string
			Line int
		}
		Matched int
	}
	if json.Unmarshal(out, &report) != nil {
		t.Fatalf("spock trace: %v\n%s", err, out)
	}
	if badLine != 0 {
		if cmd.ProcessState.ExitCode() != 14 || report.Outcome.Kind != "diverges" || report.Outcome.Line != badLine || report.Matched != badLine-1 {
			t.Fatalf("expected FIFO violation on line %d, got %v\n%s", badLine, err, out)
		}
		t.Logf("spock trace rejected FIFO inversion on line %d, matched %d/%d, exit 14", badLine, report.Matched, len(lines))
	} else if err != nil || report.Outcome.Kind != "matches" || report.Matched != len(lines) {
		t.Fatalf("trace failed: %v\n%s", err, out)
	} else {
		t.Logf("spock trace matched %d/%d, exit 0", report.Matched, len(lines))
	}
}
