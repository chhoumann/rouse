package daemon

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/chhoumann/rouse/internal/api"
	"github.com/chhoumann/rouse/internal/source"
	"github.com/chhoumann/rouse/internal/store"
	"github.com/chhoumann/rouse/internal/trace"
)

const (
	callerTrace = "4bf92f3577b34da6a3ce929d0e0e4736"
	callerSpan  = "00f067aa0ba902b7"
)

// spanLine is a span as a log consumer reads it. HTTPStatus is nil when the line
// has none.
type spanLine struct {
	TraceID    string  `json:"trace_id"`
	SpanID     string  `json:"span_id"`
	ParentID   string  `json:"parent_id"`
	Op         string  `json:"op"`
	Status     string  `json:"status"`
	DurationMS float64 `json:"duration_ms"`
	HTTPStatus *int    `json:"http_status"`
	Outcome    string  `json:"outcome"`
}

func (s spanLine) String() string {
	code := "-"
	if s.HTTPStatus != nil {
		code = fmt.Sprint(*s.HTTPStatus)
	}
	return strings.TrimSpace(strings.Join([]string{s.Op, s.Status, code, s.Outcome}, " "))
}

var (
	traceIDPattern = regexp.MustCompile(`^[0-9a-f]{32}$`)
	spanIDPattern  = regexp.MustCompile(`^[0-9a-f]{16}$`)
	spanKeys       = []string{"duration_ms", "event", "op", "parent_id", "span_id", "status", "trace_id"}
)

// parseSpans reads every line of the log and holds each to the schema.
func parseSpans(t *testing.T, log string) []spanLine {
	t.Helper()
	var out []spanLine
	for line := range strings.Lines(log) {
		var raw map[string]any
		if err := json.Unmarshal([]byte(line), &raw); err != nil {
			t.Fatalf("line is not JSON: %v\n%s", err, line)
		}
		keys := slices.Sorted(maps.Keys(raw))
		keys = slices.DeleteFunc(keys, func(k string) bool { return k == "http_status" || k == "outcome" })
		if !slices.Equal(keys, spanKeys) {
			t.Fatalf("keys = %v, want %v and maybe http_status and outcome\n%s", keys, spanKeys, line)
		}
		var s spanLine
		if err := json.Unmarshal([]byte(line), &s); err != nil {
			t.Fatal(err)
		}
		parent, isString := raw["parent_id"].(string)
		if raw["event"] != "trace.span" || !traceIDPattern.MatchString(s.TraceID) || !spanIDPattern.MatchString(s.SpanID) ||
			!isString || parent != "" && !spanIDPattern.MatchString(parent) ||
			s.Status != "ok" && s.Status != "error" || s.DurationMS < 0 {
			t.Fatalf("bad span line: %s", line)
		}
		out = append(out, s)
	}
	return out
}

// waterfall orders the spans of one trace from its root, or from the span under
// parent, and fails unless they are one unbroken chain.
func waterfall(t *testing.T, spans []spanLine, traceID, parent string) []spanLine {
	t.Helper()
	children := map[string][]spanLine{}
	n := 0
	for _, s := range spans {
		if s.TraceID == traceID {
			children[s.ParentID] = append(children[s.ParentID], s)
			n++
		}
	}
	var chain []spanLine
	for next := children[parent]; len(next) > 0 && len(chain) < n; next = children[next[0].SpanID] {
		if len(next) != 1 {
			t.Fatalf("spans %v share a parent", next)
		}
		chain = append(chain, next[0])
	}
	if len(chain) != n {
		t.Fatalf("trace %s has %d spans, but the chain under %q is %v", traceID, n, parent, chain)
	}
	return chain
}

func wantHops(t *testing.T, chain []spanLine, want ...string) {
	t.Helper()
	var got []string
	for _, s := range chain {
		got = append(got, s.String())
	}
	if !slices.Equal(got, want) {
		t.Fatalf("hops = %q, want %q", got, want)
	}
}

func traceparent(traceID, spanID, flags string) string {
	return "00-" + traceID + "-" + spanID + "-" + flags
}

// traceRig serves one route to a bot that records the traceparent of each wake.
type traceRig struct {
	*harness
	spans *syncBuffer
	mu    sync.Mutex
	heads []string
}

func newTraceRig(t *testing.T) *traceRig {
	r := &traceRig{spans: &syncBuffer{}}
	bot := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		r.mu.Lock()
		defer r.mu.Unlock()
		r.heads = append(r.heads, req.Header.Get("traceparent"))
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(bot.Close)
	opts := quiet()
	opts.Spans = r.spans
	r.harness = startIn(t, t.TempDir(), fmt.Sprintf(`
targets:
  bot: {type: webhook, url: %s}
routes:
  - name: alerts
    auth: {type: none}
    delivery_header: X-Delivery
    subject: "{{.rule}}"
    fields: {status: status}
    targets: [bot]
`, bot.URL), opts)
	return r
}

// settle waits until the store has recorded n deliveries, which their spans come
// before, and stops the daemon. Stopping it sooner would cut the last one short.
func (h *harness) settle(n int) {
	h.t.Helper()
	delivered := func() int {
		c, err := h.d.store.Counts(context.Background())
		if err != nil {
			h.t.Fatal(err)
		}
		return c.Outbox[store.Delivered]
	}
	reaches(h.t, n, "deliveries", delivered)
	if got := delivered(); got != n {
		h.t.Fatalf("%d deliveries, want %d", got, n)
	}
	h.stop()
}

func (r *traceRig) alert(traceparent, delivery, rule, status string) int {
	h := http.Header{}
	if traceparent != "" {
		h.Set("traceparent", traceparent)
	}
	if delivery != "" {
		h.Set("X-Delivery", delivery)
	}
	code, _ := r.post("/hooks/alerts", h, fmt.Sprintf(`{"rule":%q,"status":%q}`, rule, status))
	return code
}

func (r *traceRig) sent() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.heads)
}

func TestTraceRunsFromTheRequestToTheWebhook(t *testing.T) {
	t.Parallel()
	r := newTraceRig(t)
	if code := r.alert(traceparent(callerTrace, callerSpan, "fe"), "", "cpu", "firing"); code != http.StatusAccepted {
		t.Fatalf("hook = %d", code)
	}
	r.settle(1)

	chain := waterfall(t, parseSpans(t, r.spans.String()), callerTrace, callerSpan)
	wantHops(t, chain, "rouse.ingress ok 202 enqueued", "rouse.queue ok -", "rouse.deliver ok 204")
	// Of the caller's flags only sampled travels on, which this one left unset. The
	// receiver is a child of the delivery.
	if got, want := r.sent()[0], traceparent(callerTrace, chain[2].SpanID, "00"); got != want {
		t.Fatalf("the bot got traceparent %q, want %q", got, want)
	}
}

func TestTraceStartsAtABadTraceparent(t *testing.T) {
	t.Parallel()
	r := newTraceRig(t)
	bad := []string{"", "garbage", traceparent(strings.ToUpper(callerTrace), callerSpan, "01"),
		traceparent(strings.Repeat("0", 32), callerSpan, "01"), traceparent(callerTrace, callerSpan, "01")[:40],
		"ff" + traceparent(callerTrace, callerSpan, "01")[2:]}
	for i, h := range bad {
		if code := r.alert(h, "", fmt.Sprint(i), "firing"); code != http.StatusAccepted {
			t.Fatalf("traceparent %q: hook = %d, want it accepted", h, code)
		}
	}
	r.settle(len(bad))

	spans := parseSpans(t, r.spans.String())
	seen := map[string]bool{callerTrace: true}
	for _, h := range r.sent() {
		c, ok := trace.Parse(h)
		if !ok || c.Flags != "01" || seen[c.TraceID] {
			t.Fatalf("the bot got traceparent %q, want a new sampled trace", h)
		}
		seen[c.TraceID] = true
		chain := waterfall(t, spans, c.TraceID, "")
		wantHops(t, chain, "rouse.ingress ok 202 enqueued", "rouse.queue ok -", "rouse.deliver ok 204")
		if chain[2].SpanID != c.SpanID {
			t.Fatalf("the bot got span %s, want the delivery's %s", c.SpanID, chain[2].SpanID)
		}
	}
}

// A request that wakes no one still shows in its caller's trace.
func TestTraceOfARequestThatWakesNoOne(t *testing.T) {
	t.Parallel()
	r := newTraceRig(t)
	id := func(i int) string { return fmt.Sprintf("%032x", i) }
	r.alert(traceparent(id(1), callerSpan, "01"), "d1", "cpu", "firing")
	r.alert(traceparent(id(2), callerSpan, "01"), "d1", "cpu", "firing") // the same delivery
	r.alert(traceparent(id(3), callerSpan, "01"), "d2", "cpu", "firing") // the same state
	for i, path := range map[int]string{4: "/hooks/nowhere", 5: "/hooks/alerts", 6: "/api/v1/watches"} {
		r.post(path, http.Header{"Traceparent": {traceparent(id(i), callerSpan, "01")}}, "{")
	}
	r.settle(1)

	spans := parseSpans(t, r.spans.String())
	for i, want := range map[int]string{
		2: "rouse.ingress ok 200 duplicate",
		3: "rouse.ingress ok 202 suppressed",
		4: "rouse.ingress error 404",
		5: "rouse.ingress error 400",
		6: "rouse.ingress error 403",
	} {
		wantHops(t, waterfall(t, spans, id(i), callerSpan), want)
	}
	if n := len(spans); n != 8 {
		t.Fatalf("%d spans, want 3 for the wake and 5 for the rest", n)
	}
}

// Not parallel: its load is its own.
func TestTracesStayApartUnderLoad(t *testing.T) {
	r := newTraceRig(t)
	const n = 64
	var wg sync.WaitGroup
	for i := range n {
		wg.Go(func() {
			r.alert(traceparent(fmt.Sprintf("%032x", i+1), callerSpan, "01"), "", fmt.Sprint(i%8), fmt.Sprint(i))
		})
	}
	wg.Wait()
	r.settle(n)

	spans := parseSpans(t, r.spans.String())
	sent := r.sent()
	for i := range n {
		id := fmt.Sprintf("%032x", i+1)
		chain := waterfall(t, spans, id, callerSpan)
		wantHops(t, chain, "rouse.ingress ok 202 enqueued", "rouse.queue ok -", "rouse.deliver ok 204")
		if want := traceparent(id, chain[2].SpanID, "01"); !slices.Contains(sent, want) {
			t.Fatalf("no wake carried %s", want)
		}
	}
}

func TestTraceReachesACommand(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	out := filepath.Join(dir, "env")
	opts := quiet()
	spans := &syncBuffer{}
	opts.Spans = spans
	h := startIn(t, dir, fmt.Sprintf(`
targets:
  cmd: {type: exec, command: [sh, -c, 'printf %%s "$TRACEPARENT" > "$0"', %q]}
routes:
  - {name: alerts, auth: {type: none}, subject: "{{.rule}}", fields: {status: status}, targets: [cmd]}
`, out), opts)
	h.post("/hooks/alerts", http.Header{"Traceparent": {traceparent(callerTrace, callerSpan, "01")}}, `{"rule":"cpu","status":"firing"}`)
	h.settle(1)
	got, err := os.ReadFile(out)
	if err != nil {
		t.Fatal(err)
	}

	chain := waterfall(t, parseSpans(t, spans.String()), callerTrace, callerSpan)
	wantHops(t, chain, "rouse.ingress ok 202 enqueued", "rouse.queue ok -", "rouse.deliver ok -")
	if want := traceparent(callerTrace, chain[2].SpanID, "01"); string(got) != want {
		t.Fatalf("$TRACEPARENT = %q, want %q", got, want)
	}
}

func (s *stepped) deliverAll() {
	s.t.Helper()
	for {
		if more, err := s.d.outbox.DeliverOne(context.Background(), "bot"); err != nil {
			s.t.Fatal(err)
		} else if !more {
			return
		}
	}
}

// lastChain is the trace of the newest delivery.
func (s *stepped) lastChain(parent string) []spanLine {
	s.t.Helper()
	c, ok := trace.Parse(s.heads[len(s.heads)-1])
	if !ok {
		s.t.Fatalf("deliveries carried %q", s.heads)
	}
	return waterfall(s.t, parseSpans(s.t, s.spans.String()), c.TraceID, parent)
}

// Wakes that no request made start their own trace.
func TestTraceOfPolledWakesStartsWithThem(t *testing.T) {
	t.Parallel()
	s := newStepped(t, api.PolicySpec{})
	s.watch(`,"ttl":"5h"`)
	before := len(parseSpans(t, s.spans.String()))

	s.clock = s.clock.Add(2 * time.Hour)
	s.runPoll()
	if n := len(parseSpans(t, s.spans.String())); n != before {
		t.Fatalf("a poll without a change logged %d spans", n-before)
	}

	s.clock = s.clock.Add(2 * time.Hour)
	s.poll = func() string {
		s.clock = s.clock.Add(1500 * time.Millisecond)
		return "closed"
	}
	s.runPoll()
	s.clock = s.clock.Add(250 * time.Millisecond)
	s.deliverAll()
	chain := s.lastChain("")
	wantHops(t, chain, "rouse.ingress ok - enqueued", "rouse.queue ok -", "rouse.deliver ok 200")
	// The store keeps milliseconds, so a wait may read up to one longer.
	if wait := chain[1].DurationMS; chain[0].DurationMS != 1500 || wait < 250 || wait >= 251 {
		t.Fatalf("poll took %vms and queue %vms, want 1500 and 250", chain[0].DurationMS, chain[1].DurationMS)
	}

	s.clock = s.clock.Add(2 * time.Hour)
	s.d.expireDueWatches(context.Background())
	s.deliverAll()
	if len(s.heads) != 2 {
		t.Fatalf("%d deliveries, want the change and the expiry", len(s.heads))
	}
	wantHops(t, s.lastChain(""), "rouse.ingress ok - enqueued", "rouse.queue ok -", "rouse.deliver ok 200")
}

func TestTraceOfAnErrorWake(t *testing.T) {
	t.Parallel()
	s := newStepped(t, api.PolicySpec{})
	s.watch("")
	s.src.Config.Handler = http.NotFoundHandler()
	s.clock = s.clock.Add(2 * time.Hour)
	s.runPoll()
	s.deliverAll()
	wantHops(t, s.lastChain(""), "rouse.ingress ok - enqueued", "rouse.queue ok -", "rouse.deliver ok 200")
}

// The request that adds a watch is the source of its first wake.
func TestTraceOfAWatchsFirstWake(t *testing.T) {
	t.Parallel()
	s := newStepped(t, api.PolicySpec{})
	body := fmt.Sprintf(`{"kind":"http.json","ref":%q,"target":"bot","fields":{"s":"s"},"policy":{"emit_initial":true}}`, s.src.URL)
	s.traced(traceparent(callerTrace, callerSpan, "01"), "POST", "/api/v1/watches", body, http.StatusCreated)
	s.deliverAll()
	wantHops(t, s.lastChain(callerSpan), "rouse.ingress ok 201 enqueued", "rouse.queue ok -", "rouse.deliver ok 200")
}

// A folded delivery wakes through the watch it nudged, or through its route
// when that watch goes. Its trace runs on either way, also across a restart.
func TestTraceOfAFoldedDelivery(t *testing.T) {
	t.Parallel()
	setup := func(t *testing.T) (*stepped, api.Watch) {
		s := newStepped(t, api.PolicySpec{})
		w := s.watch("")
		s.traced(traceparent(callerTrace, callerSpan, "01"), "POST", "/hooks/hooks",
			fmt.Sprintf(`{"subject":%q,"s":"closed"}`, w.Subject), http.StatusAccepted)
		s.d.Close()
		s.open()
		return s, w
	}
	t.Run("reported by the watch", func(t *testing.T) {
		s, _ := setup(t)
		s.poll = func() string { return "closed" }
		s.runPoll()
		s.deliverAll()
		wantHops(t, s.lastChain(callerSpan),
			"rouse.ingress ok 202 folded", "rouse.ingress ok - enqueued", "rouse.queue ok -", "rouse.deliver ok 200")
	})
	t.Run("released to the route", func(t *testing.T) {
		s, w := setup(t)
		s.unwatch(w)
		s.deliverAll()
		wantHops(t, s.lastChain(callerSpan), "rouse.ingress ok 202 folded", "rouse.queue ok -", "rouse.deliver ok 200")
	})
}

// One delivery can nudge several watches. Each reports it in the same trace,
// though the first poll to commit drops the delivery for all of them.
func TestTraceOfADeliveryThatNudgedTwoWatches(t *testing.T) {
	t.Parallel()
	poll := func(s *stepped, w store.Watch) { s.d.pollOnce(context.Background(), w.ID, &poller{}) }
	for name, run := range map[string]func(s *stepped, due []store.Watch){
		"one after the other": func(s *stepped, due []store.Watch) {
			poll(s, due[0])
			poll(s, due[1])
		},
		"one within the other": func(s *stepped, due []store.Watch) {
			s.poll = func() string { // The source answers the first poll once the second is done.
				s.poll = func() string { return "closed" }
				poll(s, due[1])
				return "closed"
			}
			poll(s, due[0])
		},
		"across a restart": func(s *stepped, due []store.Watch) {
			poll(s, due[0])
			s.d.Close()
			s.open()
			poll(s, due[1])
		},
		"after a failed poll": func(s *stepped, due []store.Watch) {
			poll(s, due[0])
			ok := s.src.Config.Handler
			s.src.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusBadGateway) })
			poll(s, due[1])
			s.src.Config.Handler = ok
			poll(s, due[1])
		},
	} {
		t.Run(name, func(t *testing.T) {
			s := newStepped(t, api.PolicySpec{})
			w := s.watch("")
			s.watch("")
			s.traced(traceparent(callerTrace, callerSpan, "01"), "POST", "/hooks/hooks",
				fmt.Sprintf(`{"subject":%q,"s":"closed"}`, w.Subject), http.StatusAccepted)
			s.poll = func() string { return "closed" }
			due, err := s.d.store.ClaimDuePolls(context.Background(), s.clock)
			if err != nil || len(due) != 2 {
				t.Fatalf("claimed %d polls (err %v), want both watches", len(due), err)
			}
			run(s, due)
			s.deliverAll()

			children := map[string][]spanLine{}
			for _, sp := range parseSpans(t, s.spans.String()) {
				if sp.TraceID == callerTrace {
					children[sp.ParentID] = append(children[sp.ParentID], sp)
				}
			}
			hook := children[callerSpan]
			wantHops(t, hook, "rouse.ingress ok 202 folded")
			polls := children[hook[0].SpanID]
			wantHops(t, polls, "rouse.ingress ok - enqueued", "rouse.ingress ok - enqueued")
			var want []string
			for _, p := range polls {
				queued := children[p.SpanID]
				wantHops(t, queued, "rouse.queue ok -")
				sent := children[queued[0].SpanID]
				wantHops(t, sent, "rouse.deliver ok 200")
				want = append(want, traceparent(callerTrace, sent[0].SpanID, "01"))
			}
			if got := slices.Sorted(slices.Values(s.heads)); !slices.Equal(got, slices.Sorted(slices.Values(want))) {
				t.Fatalf("the bot got %q, want %q", got, want)
			}

			// The trace is spent: the next change is not the delivery's doing.
			s.poll = func() string { return "open" }
			s.clock = s.clock.Add(2 * time.Hour)
			poll(s, due[0])
			poll(s, due[1])
			s.deliverAll()
			if len(s.heads) != 4 || strings.Contains(strings.Join(s.heads[2:], " "), callerTrace) {
				t.Fatalf("the bot got %q, want two more wakes, each in a new trace", s.heads)
			}
		})
	}
}

// A body over the limit costs the sender its connection, so that the server does
// not read on. The span's writer must not hide that from the server.
func TestOversizedBodyClosesTheConnection(t *testing.T) {
	t.Parallel()
	r := newTraceRig(t)
	resp, err := http.Post(r.base+"/hooks/alerts", "application/json", strings.NewReader(`"`+strings.Repeat("x", source.MaxBody)+`"`))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusRequestEntityTooLarge || !resp.Close {
		t.Fatalf("hook: %d, close %v; want 413 and close", resp.StatusCode, resp.Close)
	}
	srv := httptest.NewServer(r.d.handler(false))
	defer srv.Close()
	resp, err = http.Post(srv.URL+"/api/v1/watches", "application/json", strings.NewReader(`{"kind":"`+strings.Repeat("x", maxAPIBody)+`"}`))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusRequestEntityTooLarge || !resp.Close {
		t.Fatalf("API: %d, close %v; want 413 and close", resp.StatusCode, resp.Close)
	}
}

// Without a sink, spans go to stderr as whole lines beside the text log.
func TestSpansDefaultToStderr(t *testing.T) {
	read, write, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	stderr := os.Stderr
	os.Stderr = write
	defer func() { os.Stderr = stderr }()
	d, err := New(Config{DB: filepath.Join(t.TempDir(), "rouse.db")}, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	d.log.Info("before")
	d.handler(false).ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("POST", "/hooks/nowhere", nil))
	write.Close()
	out, _ := io.ReadAll(read)
	text, span, _ := strings.Cut(string(out), "\n")
	if !strings.Contains(text, "msg=before") {
		t.Fatalf("stderr = %q", out)
	}
	wantHops(t, parseSpans(t, span), "rouse.ingress error 404")
}
