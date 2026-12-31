package daemon

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/chhoumann/rouse/internal/api"
	"github.com/chhoumann/rouse/internal/store"
	"github.com/chhoumann/rouse/internal/transition"
)

// A wake cap counts only when someone set it, on a route and on a watch that an
// older version stored. One of 0 keeps silencing every noisy change.
func TestNoisyWakeCapsFromConfigAndAnOldDatabase(t *testing.T) {
	t.Parallel()
	var n atomic.Int64
	src := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { fmt.Fprintf(w, `{"s":"up","n":%d}`, n.Load()) }))
	defer src.Close()
	dir := t.TempDir()
	const targets = "targets:\n  a: {type: exec, command: [\"true\"]}\n"
	h := startIn(t, dir, targets, quiet())
	ids := map[string]string{}
	for name, limit := range map[string]*int{"omitted": nil, "zero": new(0), "two": new(2)} {
		ids[name] = h.watch(api.WatchSpec{Kind: "http.json", Ref: src.URL + "/" + name, Fields: map[string]string{"s": "s", "n": "n"}, Target: "a", Interval: "20ms",
			Policy: api.PolicySpec{Noisy: []string{"n"}, MaxNoisyWakes: limit}}).ID
	}
	// The schema of the version before, with the watches in it.
	h.stop()
	h.exec(`ALTER TABLE watches DROP COLUMN failing_since`)
	h.exec(`PRAGMA user_version = 9`)

	h = startIn(t, dir, targets+`routes:
  - {name: omitted, auth: {type: none}, subject: omitted, fields: {n: n}, targets: [a], policy: {noisy: [n]}}
  - {name: zero, auth: {type: none}, subject: zero, fields: {n: n}, targets: [a], policy: {noisy: [n], max_noisy_wakes: 0}}
  - {name: two, auth: {type: none}, subject: two, fields: {n: n}, targets: [a], policy: {noisy: [n], max_noisy_wakes: 2}}
`, quiet())
	const changes = 8
	for i := range changes {
		n.Add(1)
		for name, id := range ids {
			h.polled(id)
			if code, out := h.post("/hooks/"+name, http.Header{}, fmt.Sprintf(`{"n":%d}`, i)); code != http.StatusAccepted {
				t.Fatalf("hook %s: %d %v", name, code, out)
			}
		}
	}
	for name, want := range map[string]int{"omitted": changes, "zero": 0, "two": 2} {
		if got := len(h.events("http.json:" + src.URL + "/" + name)); got != want {
			t.Errorf("watch %s: %d of %d noisy changes woke, want %d", name, got, changes, want)
		}
		// The first delivery is news. The others are noisy.
		if got := len(h.events(name)) - 1; got != min(want, changes-1) {
			t.Errorf("route %s: %d of %d noisy changes woke, want %d", name, got, changes-1, min(want, changes-1))
		}
	}
}

func seedEvents(h *harness, n int) {
	h.exec(`WITH RECURSIVE seq(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM seq WHERE i < ?)
		INSERT INTO events (stream, subject, kind, summary, transition, created_at) SELECT 's', 's', 'noisy', 'v' || i, '{}', 1 FROM seq`, n)
	h.exec(`INSERT INTO outbox (event_id, stream, target, status, next_attempt_at, created_at, delivered_at) SELECT id, 's', 'a', 'delivered', 1, 1, 1 FROM events`)
}

func TestHistoryPagesOverTheAPI(t *testing.T) {
	t.Parallel()
	h := start(t, "targets:\n  a: {type: exec, command: [\"true\"]}\n")
	const n = 2345
	seedEvents(h, n)
	ctx := t.Context()
	lists := map[string]func(p api.Page) ([]int64, api.Next, error){
		"events": func(p api.Page) (ids []int64, next api.Next, err error) {
			rows, next, err := h.client.EventsPage(ctx, "s", p)
			for _, r := range rows {
				ids = append(ids, r.ID)
			}
			return ids, next, err
		},
		"outbox": func(p api.Page) (ids []int64, next api.Next, err error) {
			rows, next, err := h.client.OutboxPage(ctx, store.Delivered, p)
			for _, r := range rows {
				ids = append(ids, r.ID)
			}
			return ids, next, err
		},
	}
	for name, list := range lists {
		all, next, err := list(api.Page{All: true})
		if err != nil || len(all) != n || next != (api.Next{}) {
			t.Fatalf("%s: all are %d rows, then %+v, %v", name, len(all), next, err)
		}
		if ids, next, err := list(api.Page{Limit: 1500}); err != nil || len(ids) != 1500 || next != (api.Next{HasMore: true, Before: ids[1499]}) {
			t.Errorf("%s: a limit of 1500 got %d rows, then %+v, %v", name, len(ids), next, err)
		}
		if ids, next, err := list(api.Page{}); err != nil || len(ids) == 0 || !next.HasMore {
			t.Errorf("%s: %d rows without a limit do not say that there are more: %+v, %v", name, len(ids), next, err)
		}
		var back, forth []int64
		for p := (api.Page{Limit: 1000}); ; {
			ids, next, err := list(p)
			if err != nil {
				t.Fatal(err)
			}
			if back = append(back, ids...); !next.HasMore {
				break
			}
			p.Before = next.Before
		}
		for p := (api.Page{Limit: 1000, After: new(int64)}); ; {
			ids, next, err := list(p)
			if err != nil {
				t.Fatal(err)
			}
			if forth = append(forth, ids...); !next.HasMore {
				break
			}
			p.After = &next.After
		}
		slices.Reverse(forth)
		if !slices.Equal(back, all) || !slices.Equal(forth, all) {
			t.Errorf("%s: %d rows back and %d forth, want the same %d", name, len(back), len(forth), n)
		}
	}
	// A client from before pages reads the same body: an array.
	srv := httptest.NewServer(h.d.handler(false))
	defer srv.Close()
	resp, err := http.Get(srv.URL + "/api/v1/events?limit=2")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var rows []map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&rows); err != nil || len(rows) != 2 || rows[0]["id"] != float64(n) {
		t.Errorf("body = %v, %v", rows, err)
	}
}

type writeRecorder struct {
	*httptest.ResponseRecorder
	largest int
}

func (w *writeRecorder) Write(p []byte) (int, error) {
	w.largest = max(w.largest, len(p))
	return w.ResponseRecorder.Write(p)
}

// A client may ask for the whole history, which must not be encoded in memory
// before the first of it is sent.
func TestHistoryIsSentRowByRow(t *testing.T) {
	t.Parallel()
	h := start(t, "targets:\n  a: {type: exec, command: [\"true\"]}\n")
	const n = 100
	seedEvents(h, n)
	for name, tc := range map[string]struct {
		handler http.HandlerFunc
		none    string
	}{
		"events": {h.d.apiEvents, "subject=none"},
		"outbox": {h.d.apiOutbox, "status=" + store.Dead},
	} {
		w := &writeRecorder{ResponseRecorder: httptest.NewRecorder()}
		tc.handler(w, httptest.NewRequest("GET", "/?limit=0", nil))
		size := w.Body.Len()
		var rows []map[string]any
		if err := json.Unmarshal(w.Body.Bytes(), &rows); err != nil || len(rows) != n {
			t.Fatalf("%s: %d rows, %v; want %d", name, len(rows), err, n)
		}
		if w.largest > 2*size/n {
			t.Errorf("%s: %d of the %d bytes for %d rows were in memory at once", name, w.largest, size, n)
		}
		w = &writeRecorder{ResponseRecorder: httptest.NewRecorder()}
		tc.handler(w, httptest.NewRequest("GET", "/?"+tc.none, nil))
		if got := w.Body.String(); got != "[]\n" {
			t.Errorf("%s: no rows are %q, want an empty array", name, got)
		}
	}
}

// Only GitHub documents a limit on what it sends. Other bodies are as large as
// their sender makes them, unless the operator sets a limit.
func TestBodySizes(t *testing.T) {
	t.Parallel()
	const mib = 1 << 20
	var size atomic.Int64
	src := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintf(w, `{"s":"ok","pad":%q}`, strings.Repeat("x", int(size.Load())))
	}))
	defer src.Close()
	const routes = `
targets:
  a: {type: exec, command: ["true"]}
routes:
  - {name: github, auth: {type: none}, delivery_header: x-github-delivery, subject: g, fields: {n: n}, targets: [a]}
  - {name: audio, auth: {type: none}, subject: a, fields: {n: n}, targets: [a]}
  - {name: small, auth: {type: none}, subject: s, fields: {n: n}, targets: [a], max_body_bytes: 1000}
  - {name: large, auth: {type: none}, delivery_header: X-GitHub-Delivery, subject: l, fields: {n: n}, targets: [a], max_body_bytes: 30000000}
`
	body := func(size int) string {
		const head, tail = `{"n":1,"pad":"`, `"}`
		return head + strings.Repeat("x", size-len(head)-len(tail)) + tail
	}
	h := start(t, routes)
	limited := start(t, "max_body_bytes: 2000\n"+routes)
	for _, tc := range []struct {
		h     *harness
		route string
		size  int
		want  int
	}{
		{h, "github", 25_000_000, http.StatusAccepted},
		{h, "github", 25_000_001, http.StatusRequestEntityTooLarge},
		{h, "audio", 30 * mib, http.StatusAccepted},
		{h, "small", 1000, http.StatusAccepted},
		{h, "small", 1001, http.StatusRequestEntityTooLarge},
		{h, "large", 26_000_000, http.StatusAccepted},
		{limited, "audio", 2000, http.StatusAccepted},
		{limited, "audio", 2001, http.StatusRequestEntityTooLarge},
		{limited, "small", 1001, http.StatusRequestEntityTooLarge},
		{limited, "large", 3000, http.StatusAccepted},
	} {
		if code, out := tc.h.post("/hooks/"+tc.route, http.Header{}, body(tc.size)); code != tc.want {
			t.Errorf("%s with %d bytes: %d %v, want %d", tc.route, tc.size, code, out, tc.want)
		}
	}

	size.Store(26 * mib)
	spec := api.WatchSpec{Kind: "http.json", Ref: src.URL, Fields: map[string]string{"s": "s"}, Target: "a", Interval: "1h", Args: map[string]string{"pad": strings.Repeat("x", 2*mib)}}
	h.watch(spec)
	if _, err := limited.client.AddWatch(t.Context(), spec, api.AddWatchOptions{}); err == nil {
		t.Error("an API body over max_body_bytes was accepted")
	}
	spec.Args = nil
	if _, err := limited.client.AddWatch(t.Context(), spec, api.AddWatchOptions{}); err == nil || !strings.Contains(err.Error(), "body exceeds 2000 bytes") {
		t.Errorf("a response over max_body_bytes: %v", err)
	}
}

func TestLimitKeysAreValidated(t *testing.T) {
	t.Parallel()
	for _, set := range []func(c *Config){
		func(c *Config) { c.MaxBodyBytes = new(int64(0)) },
		func(c *Config) { c.MaxDBBytes = new(int64(-1)) },
		func(c *Config) { c.PruneInterval = "0s" },
		func(c *Config) { c.PollBackoffMax = "soon" },
		func(c *Config) { c.HookReadTimeout = "-1s" },
		func(c *Config) { c.ShutdownTimeout = "0s" },
		func(c *Config) { c.DedupeTTL = "0s" },
		func(c *Config) {
			c.Watches = []api.WatchSpec{{ID: "w", Kind: "http.json", Ref: "http://x", Fields: map[string]string{"a": "a"}, Target: "a", PollBackoffMax: "0s"}}
		},
	} {
		cfg := testConfig(t)
		set(&cfg)
		if d, err := New(cfg, quiet()); err == nil {
			d.Close()
			t.Errorf("accepted %+v", cfg)
		}
	}
	for want, set := range map[time.Duration]func(c *Config){
		time.Hour:        func(c *Config) {},
		time.Minute:      func(c *Config) { c.DedupeTTL, c.Retention = "10m", "1m" },
		10 * time.Second: func(c *Config) { c.Retention, c.PruneInterval = "30d", "10s" },
	} {
		cfg := testConfig(t)
		set(&cfg)
		d, err := New(cfg, quiet())
		if err != nil {
			t.Fatal(err)
		}
		if d.pruneInterval != want {
			t.Errorf("prunes every %s, want %s", d.pruneInterval, want)
		}
		d.Close()
	}
}

// Without dedupe_ttl, retention or max_db_bytes nothing is ever forgotten.
func TestNothingIsPrunedWithoutAPolicy(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		cfg    string
		events int
		replay string
	}{
		"no policy":    {"", 50, outcomeDuplicate},
		"dedupe_ttl":   {"dedupe_ttl: 24h\n", 50, outcomeEnqueued},
		"retention":    {"retention: 30d\n", 0, outcomeDuplicate},
		"max_db_bytes": {"max_db_bytes: 1\n", 0, outcomeDuplicate},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := start(t, tc.cfg+`
targets:
  a: {type: exec, command: ["true"]}
routes:
  - {name: r, auth: {type: none}, delivery_header: X-Delivery, subject: r, fields: {n: n}, targets: [a]}
`)
			seedEvents(h, 50)
			h.exec(`INSERT INTO seen_deliveries VALUES ('r', 'header:old', 1)`)
			h.d.pruneOnce(t.Context())
			if got := len(h.events("s")); got != tc.events {
				t.Errorf("%d events left, want %d", got, tc.events)
			}
			_, out := h.post("/hooks/r", http.Header{"X-Delivery": {"old"}}, `{"n":1}`)
			if dup := out["duplicate"] == true; dup != (tc.replay == outcomeDuplicate) {
				t.Errorf("a replay of a delivery from 1970 got %v, want %s", out, tc.replay)
			}
		})
	}
}

func TestOutagePolicyOfAWatch(t *testing.T) {
	t.Parallel()
	src := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusBadGateway) }))
	defer src.Close()
	h := start(t, "outage_after: 2\npoll_backoff_max: 2h\ntargets:\n  a: {type: exec, command: [\"true\"]}\n")
	add := func(name string, after *api.OutageAfter, backoff string) api.Watch {
		return h.watchNoVerify(api.WatchSpec{Kind: "http.json", Ref: src.URL + "/" + name, Fields: map[string]string{"s": "s"}, Target: "a", Interval: "1h", OutageAfter: after, PollBackoffMax: backoff})
	}
	watches := map[string]api.Watch{
		"daemon":   add("daemon", nil, ""),
		"count":    add("count", &api.OutageAfter{Failures: 4}, "4h"),
		"duration": add("duration", &api.OutageAfter{For: 2 * time.Hour}, "90m"),
	}
	// Each step lets every watch poll once, hours apart, as backoffs allow.
	wokeAt := map[string]int{}
	for step := 1; step <= 6; step++ {
		for name, w := range watches {
			var st store.Watch
			eventually(t, fmt.Sprintf("failure %d of %s", step, name), func() bool {
				st, _ = h.d.store.Watch(t.Context(), w.ID)
				return st.ConsecutiveFailures == step
			})
			if st.ErrorWoken && wokeAt[name] == 0 {
				wokeAt[name] = step
			}
			if want := map[string]time.Duration{"daemon": 2 * time.Hour, "count": 4 * time.Hour, "duration": 90 * time.Minute}[name]; step == 6 {
				if got := st.NextPollAt.Sub(st.LastPollAt); got < want || got > want+time.Minute {
					t.Errorf("%s: polls %s apart in the end, want %s", name, got, want)
				}
			}
		}
		if step < 6 {
			h.pass(5 * time.Hour)
		}
	}
	for name, want := range map[string]int{"daemon": 2, "count": 4, "duration": 2} {
		if wokeAt[name] != want || len(h.events(watches[name].Subject)) != 1 {
			t.Errorf("%s: an outage at failure %d with %d wakes, want failure %d and one", name, wokeAt[name], len(h.events(watches[name].Subject)), want)
		}
	}
}

// A schedule that the database cannot give is asked for again after a backoff,
// neither at once nor an hour later, and an expiry that fails holds up no poll.
func TestPollLoopBacksOffOnErrors(t *testing.T) {
	t.Parallel()
	var hits atomic.Int64
	src := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.Write([]byte(`{"s":1}`))
	}))
	defer src.Close()
	var logs syncBuffer
	opts := quiet()
	opts.Log = slog.New(slog.NewTextHandler(&logs, nil))
	h := startIn(t, t.TempDir(), "targets:\n  a: {type: exec, command: [\"true\"]}\n", opts)
	w := h.watch(api.WatchSpec{Kind: "http.json", Ref: src.URL, Fields: map[string]string{"s": "s"}, Target: "a", Interval: "300ms"})
	h.exec(`CREATE TRIGGER refuse BEFORE UPDATE OF next_poll_at ON watches BEGIN SELECT RAISE(ABORT, 'refused'); END`)
	time.Sleep(time.Second)
	h.exec(`DROP TRIGGER refuse`)
	h.polled(w.ID)
	// Backoffs of 25 to 200 ms, half of that at least.
	if n := strings.Count(logs.String(), "refused"); n < 1 || n > 30 {
		t.Errorf("%d tries in a second", n)
	}

	h.exec(`INSERT INTO watches (id, subject, spec, origin, status, interval_ms, next_poll_at, expires_at, created_at) VALUES ('bad', 's', '{', 'api', 'active', 1000, 1, 1, 1)`)
	signal(h.d.pollWake)
	eventually(t, "the bad watch to fail to expire", func() bool { return strings.Contains(logs.String(), "expire watches") })
	h.polled(w.ID)
	h.polled(w.ID)

	// The healthy watch wakes the loop all the time. The bad one waits its turn.
	tries := func() int { return strings.Count(logs.String(), "expire watches") }
	before, polls := tries(), hits.Load()
	for range 200 {
		signal(h.d.pollWake)
		time.Sleep(5 * time.Millisecond)
	}
	if n := tries() - before; n < 2 || n > 15 { // Each 100 to 200 ms.
		t.Errorf("%d tries to expire the watch in a second", n)
	}
	if hits.Load() == polls {
		t.Error("the healthy watch was not polled")
	}
}

// pipeDaemon serves a daemon with a token in a synctest bubble. Its route takes
// deliveries, and its history does not fit in a pipe.
func pipeDaemon(t *testing.T, cfg Config) *Daemon {
	d, err := New(cfg, quiet())
	if err != nil {
		t.Fatal(err)
	}
	return d
}

// What a client may take its time over is each piece, not the whole.
func TestSlowClientsAreServedAndStalledOnesAreNot(t *testing.T) {
	t.Setenv("ROUSE_TOKEN", "tok")
	const auth = "Host: rouse\r\nAuthorization: Bearer tok\r\n"
	cfg := testConfig(t)
	cfg.UnixSocket = ""
	hook := RouteConfig{Name: "r", Targets: []string{"a"}}
	hook.Auth.Type, hook.Subject, hook.Fields = "none", "s", map[string]string{"n": "n"}
	cfg.Routes = []RouteConfig{hook}
	run := func(name string, test func(t *testing.T, d *Daemon)) {
		t.Run(name, func(t *testing.T) {
			cfg.DB = filepath.Join(t.TempDir(), "rouse.db")
			synctest.Test(t, func(t *testing.T) { test(t, pipeDaemon(t, cfg)) })
		})
	}
	run("slow reader of a long answer", func(t *testing.T, d *Daemon) {
		policy, _ := transition.Compile(transition.PolicyConfig{EmitInitial: true})
		if _, err := d.store.Apply(t.Context(), d.now(), store.Batch{Updates: []store.Update{{Stream: "s", Subject: "s",
			Eval: func(prev transition.Snapshot) (transition.Snapshot, *transition.Transition, error) {
				return transition.Evaluate(prev, transition.Observation{"pad": strings.Repeat("x", 1<<20)}, policy, d.now())
			}}}}); err != nil {
			t.Fatal(err)
		}
		client := servePipe(t, d)
		began := time.Now()
		fmt.Fprintf(client, "GET /api/v1/events HTTP/1.1\r\n%s\r\n", auth)
		slow := readerFunc(func(p []byte) (int, error) {
			time.Sleep(5 * time.Second)
			return client.Read(p)
		})
		resp, err := http.ReadResponse(bufio.NewReaderSize(slow, 32<<10), nil)
		if err != nil {
			t.Fatal(err)
		}
		var events []api.Event
		if err := json.NewDecoder(resp.Body).Decode(&events); err != nil || len(events) != 1 {
			t.Errorf("after %s: %d events, %v", time.Since(began), len(events), err)
		}
		if took := time.Since(began); took < time.Minute {
			t.Errorf("read in %s, too fast to tell", took)
		}
	})
	run("slow writer of a watch", func(t *testing.T, d *Daemon) {
		client := servePipe(t, d)
		body := `{"kind":"http.json","ref":"http://x","fields":{"a":"a"},"target":"a","interval":"1000h"}`
		fmt.Fprintf(client, "POST /api/v1/watches?no_verify=true HTTP/1.1\r\n%sContent-Length: %d\r\n\r\n", auth, len(body))
		for _, b := range []byte(body) {
			time.Sleep(time.Second)
			client.Write([]byte{b})
		}
		if resp, err := http.ReadResponse(bufio.NewReader(client), nil); err != nil || resp.StatusCode != http.StatusCreated {
			t.Errorf("%+v, %v", resp, err)
		}
	})
	for name, tc := range map[string]struct {
		request string
		want    time.Duration
	}{
		"half a header":               {"GET /healthz HTTP/1.1\r\n", headerTimeout},
		"an idle connection":          {"", headerTimeout},
		"half a delivery":             {"POST /hooks/r HTTP/1.1\r\nHost: rouse\r\nContent-Length: 9\r\n\r\n{", defaultHookReadTimeout},
		"half a body without a token": {"POST /api/v1/watches HTTP/1.1\r\nHost: rouse\r\nContent-Length: 9\r\n\r\n{", headerTimeout},
		"half a body with a token":    {"POST /api/v1/watches HTTP/1.1\r\n" + auth + "Content-Length: 9\r\n\r\n{", stallTimeout},
	} {
		run(name, func(t *testing.T, d *Daemon) {
			client := servePipe(t, d)
			began := time.Now()
			go io.WriteString(client, tc.request)
			io.Copy(io.Discard, client)
			if took := time.Since(began); took < tc.want || took > tc.want+time.Second {
				t.Errorf("disconnected after %s, want %s", took, tc.want)
			}
		})
	}
}

type readerFunc func([]byte) (int, error)

func (f readerFunc) Read(p []byte) (int, error) { return f(p) }

// A shutdown lets a request under way finish, until shutdown_timeout if there is
// one.
func TestShutdownDrains(t *testing.T) {
	for name, tc := range map[string]struct {
		timeout string
		served  bool
	}{"without a timeout": {"", true}, "within the timeout": {"9s", true}, "past the timeout": {"3s", false}} {
		t.Run(name, func(t *testing.T) {
			cfg := testConfig(t)
			cfg.UnixSocket, cfg.ShutdownTimeout = "", tc.timeout
			hook := RouteConfig{Name: "r", Targets: []string{"a"}}
			hook.Auth.Type, hook.Subject, hook.Fields = "none", "s", map[string]string{"n": "n"}
			cfg.Routes = []RouteConfig{hook}
			synctest.Test(t, func(t *testing.T) {
				d := pipeDaemon(t, cfg)
				ln := &pipeListener{conns: make(chan net.Conn), done: make(chan struct{})}
				d.httpLn = ln
				ctx, stop := context.WithCancel(t.Context())
				served := make(chan error, 1)
				go func() { served <- d.Serve(ctx) }()
				client, server := net.Pipe()
				defer client.Close()
				ln.conns <- server
				fmt.Fprintf(client, "POST /hooks/r HTTP/1.1\r\nHost: rouse\r\nContent-Length: 7\r\n\r\n{\"n\"")
				synctest.Wait()
				began := time.Now()
				stop()
				go func() {
					time.Sleep(8 * time.Second) // Past the 5 that a shutdown used to take at most.
					io.WriteString(client, `:1}`)
				}()
				resp, err := http.ReadResponse(bufio.NewReader(client), nil)
				if got := err == nil && resp.StatusCode == http.StatusAccepted; got != tc.served {
					t.Errorf("served %v after %s, want %v: %+v, %v", got, time.Since(began), tc.served, resp, err)
				}
				if err := <-served; err != nil {
					t.Error(err)
				}
				if took := time.Since(began); took > 9*time.Second || !tc.served && took > 4*time.Second {
					t.Errorf("the shutdown took %s", took)
				}
				time.Sleep(10 * time.Second) // Both ends of the connection go before the bubble does.
			})
		})
	}
}

// A webhook gets the whole of a summary that names more than fits in one
// environment variable.
func TestLongSummaryReachesAWebhookWhole(t *testing.T) {
	t.Parallel()
	bot := newWakeRecorder(t)
	h := start(t, fmt.Sprintf(`
targets:
  bot: {type: webhook, url: %s}
routes:
  - {name: r, auth: {type: none}, subject: s, fields: {m: m}, targets: [bot]}
`, bot.srv.URL))
	keys := map[string]int{}
	var want []string
	for i := range 10_000 {
		key := fmt.Sprintf("key-%05d", i)
		keys[key] = i
		want = append(want, "+"+key)
	}
	var body bytes.Buffer
	json.NewEncoder(&body).Encode(map[string]any{"m": keys})
	h.post("/hooks/r", http.Header{}, `{"m":{}}`)
	h.post("/hooks/r", http.Header{}, body.String())
	eventually(t, "both wakes", func() bool { return len(bot.got()) == 2 })
	if got := bot.got()[1].Summary; got != "s: m changed ("+strings.Join(want, ", ")+")" {
		t.Errorf("the summary has %d bytes", len(got))
	}
}

// The limit is for the whole body, also for what follows the watch in it.
func TestAPIBodyIsReadToItsEnd(t *testing.T) {
	t.Parallel()
	const limit = 256
	h := start(t, fmt.Sprintf("max_body_bytes: %d\ntargets:\n  a: {type: exec, command: [\"true\"]}\n", limit))
	srv := httptest.NewServer(h.d.handler(false))
	defer srv.Close()
	const watch = `{"kind":"http.json","ref":"http://127.0.0.1:1/x","fields":{"s":"s"},"target":"a","interval":"24h"}`
	pad := func(n int) string { return watch + strings.Repeat(" ", n-len(watch)) }
	stored := 0
	for _, tc := range []struct {
		name, body string
		want       int
	}{
		{"short", watch, http.StatusCreated},
		{"newline", watch + "\n", http.StatusCreated},
		{"at the limit", pad(limit), http.StatusCreated},
		{"one over", pad(limit + 1), http.StatusRequestEntityTooLarge},
		{"far over", pad(3000), http.StatusRequestEntityTooLarge},
		{"second value", watch + " {}", http.StatusBadRequest},
		{"garbage", watch + "x", http.StatusBadRequest},
		{"stray brace", watch + "}", http.StatusBadRequest},
	} {
		for _, chunked := range []bool{false, true} {
			var body io.Reader = strings.NewReader(tc.body)
			if chunked {
				body = io.MultiReader(body) // Of unknown length.
			}
			resp, err := http.Post(srv.URL+"/api/v1/watches?no_verify=true", "application/json", body)
			if err != nil {
				t.Fatal(err)
			}
			resp.Body.Close()
			if tc.want == http.StatusCreated {
				stored++
			}
			ws, err := h.client.WatchesFiltered(t.Context(), api.WatchListOptions{})
			if err != nil {
				t.Fatal(err)
			}
			if resp.StatusCode != tc.want || len(ws) != stored {
				t.Errorf("%s, chunked %v: %d with %d watches stored, want %d with %d", tc.name, chunked, resp.StatusCode, len(ws), tc.want, stored)
				stored = len(ws)
			}
		}
	}
}

// Once a shutdown begins, no listener takes a request, whichever one still
// serves its last.
func TestShutdownClosesEveryListenerAtOnce(t *testing.T) {
	t.Parallel()
	for _, held := range []string{"unix", "tcp"} {
		t.Run(held, func(t *testing.T) {
			t.Parallel()
			h := start(t, `
hook_read_timeout: 1m
targets:
  a: {type: exec, command: ["true"]}
routes:
  - {name: r, auth: {type: none}, subject: s, fields: {n: n}, targets: [a]}
`)
			addr := map[string]string{"unix": h.d.cfg.UnixSocket, "tcp": h.d.HTTPAddr()}
			conn, err := net.Dial(held, addr[held])
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			fmt.Fprintf(conn, "POST /hooks/r HTTP/1.1\r\nHost: rouse\r\nExpect: 100-continue\r\nContent-Length: 7\r\n\r\n")
			answer := bufio.NewReader(conn)
			if line, err := answer.ReadString('\n'); err != nil || !strings.Contains(line, "100") {
				t.Fatalf("%q, %v", line, err) // The handler now reads the body.
			}
			answer.ReadString('\n')

			stopped := make(chan struct{})
			go func() { defer close(stopped); h.stop() }()
			for network, a := range addr {
				eventually(t, "the "+network+" listener to close", func() bool {
					c, err := net.Dial(network, a)
					if err == nil {
						c.Close()
					}
					return err != nil
				})
			}
			select {
			case <-stopped:
				t.Fatal("the shutdown did not wait for the request under way")
			default:
			}
			io.WriteString(conn, `{"n":1}`)
			if resp, err := http.ReadResponse(answer, nil); err != nil || resp.StatusCode != http.StatusAccepted {
				t.Errorf("the request under way got %+v, %v", resp, err)
			}
			<-stopped
		})
	}
}
