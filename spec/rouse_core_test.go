package spec_test

import (
	"bytes"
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
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/chhoumann/rouse/internal/outbox"
	"github.com/chhoumann/rouse/internal/store"
	"github.com/chhoumann/rouse/internal/target"
	"github.com/chhoumann/rouse/internal/transition"
)

// spock finds the binary in SPOCK_BIN, which check-spock.sh sets, or on PATH.
func spock(t *testing.T, args ...string) *exec.Cmd {
	t.Helper()
	bin := os.Getenv("SPOCK_BIN")
	if bin == "" {
		var err error
		if bin, err = exec.LookPath("spock"); err != nil {
			t.Skip("spock is not installed; spec/check-spock.sh fetches it")
		}
	}
	return exec.CommandContext(t.Context(), bin, args...)
}

func TestSpockModel(t *testing.T) {
	if os.Getenv("SPOCK_BIN") == "" {
		t.Skip("exhaustive; run spec/check-spock.sh")
	}
	// TLC finds the same counts with the .tla and .cfg files, liveness included.
	type size struct{ distinct, depth int }
	fixed := map[string]size{
		"rouse_core": {1466140, 22},
		"budget":     {585188, 17},
		"coalesce":   {1088839, 35},
		"fifo":       {790547, 37},
	}
	// No --model, which would skip the laws.
	cmd := spock(t, "check", ".", "--exact", "--no-cache", "--json")
	var diagnostics bytes.Buffer
	cmd.Stderr = &diagnostics
	out, checkErr := cmd.Output()
	t.Logf("spock check: %s%s", out, &diagnostics)
	for dec := json.NewDecoder(bytes.NewReader(out)); dec.More(); {
		var result struct {
			Model           string
			Passed          bool
			Outcome         struct{ Kind, Name, Message string }
			Distinct, Depth int
			Unchecked       []any
		}
		must(t, dec.Decode(&result))
		want, isFixed := fixed[result.Model]
		delete(fixed, result.Model)
		t.Run(result.Model, func(t *testing.T) {
			got := size{result.Distinct, result.Depth}
			switch broken := result.Outcome.Kind != "ok"; {
			case !result.Passed || len(result.Unchecked) != 0:
				t.Fatalf("not the outcome this model expects: %+v, unchecked %v", result.Outcome, result.Unchecked)
			case isFixed && (broken || got != want):
				t.Fatalf("%+v with %+v, want ok with TLC's %+v", result.Outcome, got, want)
			case !isFixed && !(broken && strings.HasPrefix(result.Model, "law_")):
				t.Fatalf("%+v from a model without TLC's size, which must be a law and break its property", result.Outcome)
			}
		})
	}
	if len(fixed) != 0 {
		t.Errorf("spock did not check %v", fixed)
	}
	must(t, checkErr)
}

var core = spec{file: "RouseCore.spock", model: "rouse_core"}

// spec is a model for a trace to follow, with the constants it changes. The
// bounds on changes, faults and the like only keep an exhaustive check finite,
// so a trace lifts them.
type spec struct {
	file, model string
	consts      map[string]string
}

var bound = regexp.MustCompile(`(const MAX_(?:CHANGES|FAULTS|EXPIRIES|REPLAYS|POLLS|RETRIES)) = \d+;`)

// write writes the spec for a trace of the given length. A step uses up at most
// one of each bound, so the length is always enough.
func (s spec) write(t *testing.T, steps int) string {
	t.Helper()
	src, err := os.ReadFile(s.file)
	must(t, err)
	text := bound.ReplaceAllString(string(src), fmt.Sprintf("$1 = %d;", steps))
	for name, value := range s.consts {
		def := regexp.MustCompile(`const ` + name + ` = [^;]+;`)
		if !def.MatchString(text) {
			t.Fatalf("%s has no constant %s", s.file, name)
		}
		text = def.ReplaceAllString(text, "const "+name+" = "+value+";")
	}
	path := filepath.Join(t.TempDir(), s.file)
	must(t, os.WriteFile(path, []byte(text), 0o600))
	return path
}

func TestSpockPollRestart(t *testing.T) {
	t.Parallel()
	r := newTrace(t, observation(0, 0), "n", "2", new(1))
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
	checkTrace(t, core, r.lines, 0)

	t.Run("rejectFIFOInversion", func(t *testing.T) {
		// Make t2 claim the newer wake while its head is still pending.
		fifo[0], fifo[1] = fifo[1], fifo[0]
		checkTrace(t, core, r.lines, fifoLine)
	})
}

func TestSpockWebhookRetry(t *testing.T) {
	t.Parallel()
	r := newTrace(t, observation(0, 0), "s", "1", new(1))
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
	checkTrace(t, core, r.lines, 0)
}

func TestSpockWebhookCompletion(t *testing.T) {
	t.Parallel()
	r := newTrace(t, observation(1, 0), "s", "1", new(1))
	r.receive(r.send("d1"))
	r.change(0, 0)
	r.receive(r.send("")) // The completed snapshot is final.
	r.deliver("t1", store.Delivered)
	r.deliver("t2", store.Dead)
	checkTrace(t, core, r.lines, 0)
}

// Without max_noisy_wakes every noisy change wakes. The spec has no word for no
// cap, but one that the trace cannot reach comes to the same.
func TestSpockUncappedNoisyWakes(t *testing.T) {
	t.Parallel()
	const changes = 12
	uncapped := spec{"RouseCore.spock", "rouse_core", map[string]string{
		"TERMINAL_NOISY": "{}", "MAX_NOISY": fmt.Sprint(changes),
	}}
	r := newTrace(t, observation(0, 0), "s", "1", nil)
	_, _, err := r.store.InsertWatchWithBaseline(t.Context(), store.Watch{ID: "w", Subject: "subject", Spec: json.RawMessage(`{}`)}, r.now, nil)
	must(t, err)
	r.poll()
	for i := range changes {
		r.change(0, (i+1)%2)
		r.poll()
	}
	if events, _, err := r.store.EventsPage(t.Context(), "", store.Page{}); err != nil || len(events) != changes {
		t.Fatalf("%d of %d noisy changes woke, %v", len(events), changes, err)
	}
	checkTrace(t, uncapped, r.lines, 0)
}

// Random polls, webhooks, gates, TTL expiries and deliveries. A substantive
// change resets the budget here without completing the subject. The store keeps
// polls and webhooks in separate streams, so each walk has one source.
func TestSpockRandomTransitions(t *testing.T) {
	t.Parallel()
	random := spec{"RouseCore.spock", "rouse_core", map[string]string{
		"SUB_VALS": "{0, 1, 2}", "TERMINAL": "{2}", "TERMINAL_NOISY": "{}", "MAX_NOISY": "2",
	}}
	for seed := range uint64(8) {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			t.Parallel()
			rng := rand.New(rand.NewPCG(seed, 1))
			r := newTrace(t, observation(0, 0), "s", "2", new(2))
			_, _, err := r.store.InsertWatchWithBaseline(t.Context(), store.Watch{ID: "w", Subject: "subject", Spec: json.RawMessage(`{}`)}, r.now, nil)
			must(t, err)
			var inbox []message
			for range 40 {
				r.now = r.now.Add(time.Second)
				r.open = rng.IntN(4) > 0
				switch op := rng.IntN(10); {
				case op < 3:
					s, n := r.world["s"].(int), rng.IntN(3)
					if rng.IntN(3) == 0 {
						s = (s + 1) % 2
					}
					if rng.IntN(25) == 0 {
						s = 2
					}
					if next := observation(s, n); !maps.Equal(next, r.world) {
						r.change(s, n)
					}
				case op < 6 && seed%2 == 0:
					r.poll()
				case op < 6 && len(inbox) > 0:
					r.receive(inbox[rng.IntN(len(inbox))])
				case op == 6:
					id := ""
					if !slices.ContainsFunc(inbox, func(m message) bool { return m.ID == "d1" }) {
						id = "d1"
					}
					m := message{id, r.world}
					if !slices.ContainsFunc(inbox, func(o message) bool { return o.ID == id && maps.Equal(o.State, m.State) }) {
						inbox = append(inbox, r.send(id))
					}
				case op == 7:
					if n, err := r.store.PruneDeliveries(t.Context(), r.now); err != nil {
						t.Fatal(err)
					} else if n > 0 {
						r.step("expire")
					}
				default:
					name := []string{"t1", "t2"}[rng.IntN(2)]
					if _, due, err := r.store.NextAttemptAt(t.Context(), name); err != nil {
						t.Fatal(err)
					} else if due {
						r.now = r.now.Add(outbox.DefaultBackoffMax)
						r.deliver(name, []string{store.Delivered, store.Delivered, store.Pending}[rng.IntN(3)])
					}
				}
			}
			checkTrace(t, random, r.lines, 0)
		})
	}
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
	open           bool // the emit gate for the next evaluation
	policies       map[bool]transition.Policy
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

func newTrace(t *testing.T, world transition.Observation, field, terminal string, maxNoisy *int) *trace {
	spock(t) // Skips without the binary.
	r := &trace{t: t, path: filepath.Join(t.TempDir(), "rouse.db"), now: time.Unix(1, 0), open: true, policies: map[bool]transition.Policy{}, world: world}
	cfg := transition.PolicyConfig{
		Noisy: []string{"n"}, MaxNoisyWakes: maxNoisy,
		AutoComplete: transition.Match{field: {In: []string{terminal}}},
	}
	var err error
	r.policies[true], err = transition.Compile(cfg)
	must(t, err)
	cfg.SuppressWhen = transition.Match{"s": {In: []string{"0", "1", "2"}}}
	r.policies[false], err = transition.Compile(cfg)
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
	r.step("poll", r.open)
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
	r.step("receive", m, r.open)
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
			return transition.Evaluate(prev, obs, r.policies[r.open], r.now)
		},
	}}
	_, err := r.store.Apply(r.t.Context(), r.now, b)
	return err
}

// deliver has the worker claim one wake for the target and answers it as wanted.
// It holds the response until it has observed the worker's committed claim.
func (r *trace) deliver(name, want string) {
	t := r.t
	arrived, release := make(chan struct{}), make(chan struct{})
	answer := sync.OnceFunc(func() { close(release) })
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		close(arrived)
		<-release
		if want != store.Delivered {
			w.WriteHeader(http.StatusServiceUnavailable)
		}
	}))
	defer srv.Close()
	defer answer()
	worker := outbox.Worker{
		Store: r.store, Targets: map[string]*target.Target{},
		Now: func() time.Time { return r.now }, Log: slog.New(slog.DiscardHandler),
	}
	// The worker knows both targets, or it would bury the other's wakes.
	for _, n := range []string{"t1", "t2"} {
		cfg := target.Config{Type: "webhook", URL: srv.URL, Coalesce: n == "t1"}
		if want == store.Dead {
			cfg.MaxAttempts = 1
		}
		dest, err := target.New(n, cfg)
		must(t, err)
		worker.Targets[n] = dest
	}
	db, err := sql.Open("sqlite", r.path+"?_pragma=busy_timeout(5000)")
	must(t, err)
	defer db.Close()
	allow := refuseClaims(t, db, "other", "NEW.target <> '"+name+"'")
	stop := start(t, &worker)
	select {
	case <-arrived:
		r.step("claim", name)
	case <-time.After(time.Minute):
		t.Fatalf("no request for %s", name)
	}
	finish(t, db, answer, stop)
	allow()
	if want == store.Delivered {
		r.step("deliver", name)
	} else {
		r.step("fail", name, want)
	}
}

// start runs the worker until stop.
func start(t *testing.T, w *outbox.Worker) (stop func()) {
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { defer close(done); w.Run(ctx) }()
	return func() { cancel(); <-done }
}

// refuseClaims has the database refuse to claim the rows that meet cond until allow.
func refuseClaims(t *testing.T, db *sql.DB, name, cond string) (allow func()) {
	t.Helper()
	_, err := db.Exec(`CREATE TRIGGER ` + name + ` BEFORE UPDATE OF status ON outbox
		WHEN NEW.status = 'delivering' AND ` + cond + ` BEGIN SELECT RAISE(ABORT, 'refused'); END`)
	must(t, err)
	return func() {
		_, err := db.Exec(`DROP TRIGGER ` + name)
		must(t, err)
	}
}

// finish answers the delivery that a worker has in flight and stops the worker
// once it has recorded the outcome, before it claims the next wake.
func finish(t *testing.T, db *sql.DB, answer, stop func()) {
	t.Helper()
	allow := refuseClaims(t, db, "next", "true")
	answer()
	for deadline := time.Now().Add(time.Minute); ; time.Sleep(time.Millisecond) {
		var delivering int
		must(t, db.QueryRow(`SELECT COUNT(*) FROM outbox WHERE status = 'delivering'`).Scan(&delivering))
		if delivering == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the worker did not record the outcome")
		}
	}
	stop()
	allow()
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
	events, _, err := r.store.EventsPage(t.Context(), "", store.Page{})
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
	rows, _, err := r.store.OutboxPage(t.Context(), "", store.Page{})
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

func checkTrace(t *testing.T, sp spec, lines []line, badLine int) {
	t.Helper()
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	for _, l := range lines {
		must(t, enc.Encode(l))
	}
	path := filepath.Join(t.TempDir(), "trace.jsonl")
	must(t, os.WriteFile(path, buf.Bytes(), 0600))
	cmd := spock(t, "trace", sp.write(t, len(lines)), path, "--model", sp.model, "--no-daemon", "--json")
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
			t.Fatalf("expected line %d to diverge, got %v\n%s", badLine, err, out)
		}
		t.Logf("spock trace rejected line %d, matched %d/%d, exit 14", badLine, report.Matched, len(lines))
	} else if err != nil || report.Outcome.Kind != "matches" || report.Matched != len(lines) {
		t.Fatalf("trace failed: %v\n%s\n%s", err, out, buf.Bytes())
	} else {
		t.Logf("spock trace matched %d/%d, exit 0", report.Matched, len(lines))
	}
}
