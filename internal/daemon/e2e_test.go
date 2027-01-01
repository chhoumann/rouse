package daemon

import (
	"bufio"
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"html"
	"io"
	"log/slog"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/chhoumann/rouse/internal/api"
	"github.com/chhoumann/rouse/internal/fakegithub"
	"github.com/chhoumann/rouse/internal/store"
	"github.com/chhoumann/rouse/internal/target"
	"github.com/chhoumann/rouse/internal/transition"
)

// TestMain sets the tokens for the whole package: a test that sets one itself
// cannot run in parallel. The shell of a rouse user has its own ROUSE_TOKEN.
func TestMain(m *testing.M) {
	os.Setenv("GITHUB_TOKEN", "test-token")
	os.Unsetenv("ROUSE_TOKEN")
	os.Exit(m.Run())
}

type wakeRecorder struct {
	mu    sync.Mutex
	down  bool
	wakes []target.Envelope
	srv   *httptest.Server
}

func newWakeRecorder(t *testing.T) *wakeRecorder {
	r := &wakeRecorder{}
	r.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		r.mu.Lock()
		defer r.mu.Unlock()
		if r.down {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		body, _ := io.ReadAll(req.Body)
		var env target.Envelope
		if err := json.Unmarshal(body, &env); err != nil {
			t.Errorf("target got a non-envelope body: %s", body)
		}
		r.wakes = append(r.wakes, env)
	}))
	t.Cleanup(r.srv.Close)
	return r
}

func (r *wakeRecorder) setDown(down bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.down = down
}

func (r *wakeRecorder) got() []target.Envelope {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]target.Envelope(nil), r.wakes...)
}

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// reaches waits until count is at least n. The time limit is eventually's for each
// step up, so a slow host may take a while, but a count that is stuck fails.
func reaches(t *testing.T, n int, what string, count func() int) {
	t.Helper()
	for got := 0; got < n; {
		before := got
		eventually(t, fmt.Sprintf("more than %d of %d %s", before, n, what), func() bool {
			got = count()
			return got > before
		})
	}
}

// testClock is the real clock until harness.pass moves it ahead.
type testClock struct{ ahead atomic.Int64 }

func (c *testClock) now() time.Time { return time.Now().UTC().Add(time.Duration(c.ahead.Load())) }

type harness struct {
	t      *testing.T
	d      *Daemon
	clock  *testClock
	client *api.Client
	base   string
	// stop shuts the daemon down and waits for it. Cleanup calls it too.
	stop func()
}

// shortSocketDir works around macOS's 104-byte cap on Unix socket paths;
// t.TempDir paths run longer.
func shortSocketDir(t *testing.T) string {
	dir, err := os.MkdirTemp("", "rouse")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	return dir
}

func quiet() Options {
	return Options{Version: "test", Log: slog.New(slog.DiscardHandler), Spans: io.Discard, BackoffBase: 50 * time.Millisecond, BackoffMax: 200 * time.Millisecond}
}

func start(t *testing.T, cfgYAML string) *harness {
	t.Helper()
	return startIn(t, t.TempDir(), cfgYAML, quiet())
}

// migratedDB is an empty database with the current schema. Harnesses copy it,
// because running every migration costs more than most tests do. The store tests
// and the smoke test of the binary create theirs from nothing.
var migratedDB = sync.OnceValues(func() ([]byte, error) {
	dir, err := os.MkdirTemp("", "rouse")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(dir)
	path := filepath.Join(dir, "rouse.db")
	s, err := store.Open(path)
	if err != nil {
		return nil, err
	}
	if err := s.Close(); err != nil {
		return nil, err
	}
	return os.ReadFile(path)
})

// startIn serves cfgYAML with its database in dir, so a second call on the
// same dir restarts rouse on the same database.
func startIn(t *testing.T, dir, cfgYAML string, opts Options) *harness {
	t.Helper()
	cfgYAML += fmt.Sprintf("\ndb: %s\nunix_socket: %s\nlisten: 127.0.0.1:0\n", filepath.Join(dir, "rouse.db"), filepath.Join(shortSocketDir(t), "s"))
	// A database or a link to one, also a dangling link, is the test's own.
	if dbs, _ := filepath.Glob(filepath.Join(dir, "*.db")); len(dbs) == 0 {
		empty, err := migratedDB()
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "rouse.db"), empty, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	path := filepath.Join(dir, "rouse.yaml")
	if err := os.WriteFile(path, []byte(cfgYAML), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := LoadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	clock := &testClock{}
	if opts.Now == nil {
		opts.Now = clock.now
	}
	d, err := New(cfg, opts)
	if err != nil {
		t.Fatal(err)
	}
	// Tests poll every 20ms, which spends a minute of GitHub's budget in seconds.
	d.github.PointsPerMinute = math.MaxInt
	if err := d.Listen(); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- d.Serve(ctx) }()
	stop := sync.OnceFunc(func() {
		// The server waits 5 seconds for a connection that was dialed but never used.
		http.DefaultClient.CloseIdleConnections()
		cancel()
		if err := <-done; err != nil {
			t.Errorf("serve: %v", err)
		}
	})
	t.Cleanup(stop)
	return &harness{t: t, d: d, clock: clock, client: api.NewClient("", "", cfg.UnixSocket), base: "http://" + d.HTTPAddr(), stop: stop}
}

// syncBuffer is a log sink a test can read while the daemon writes to it.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// pass moves the daemon's clock ahead, and wakes its poll loop as the loop's own
// timer would.
func (h *harness) pass(d time.Duration) {
	h.clock.ahead.Add(int64(d))
	signal(h.d.pollWake)
}

// events lists a subject's events oldest first.
func (h *harness) events(subject string) []api.Event {
	h.t.Helper()
	out, _, err := h.client.EventsPage(context.Background(), subject, api.Page{Limit: 1000})
	if err != nil {
		h.t.Fatal(err)
	}
	slices.Reverse(out)
	return out
}

func (h *harness) watch(spec api.WatchSpec) api.Watch {
	h.t.Helper()
	w, err := h.client.AddWatch(context.Background(), spec, api.AddWatchOptions{})
	if err != nil {
		h.t.Fatal(err)
	}
	return w
}

func (h *harness) watchNoVerify(spec api.WatchSpec) api.Watch {
	h.t.Helper()
	w, err := h.client.AddWatch(context.Background(), spec, api.AddWatchOptions{NoVerify: true})
	if err != nil {
		h.t.Fatal(err)
	}
	return w
}

func (h *harness) get(id string) api.Watch {
	h.t.Helper()
	w, err := h.client.Watch(context.Background(), id)
	if err != nil {
		h.t.Fatal(err)
	}
	return w
}

// polled waits until a poll of the watch that started after the call has
// committed, so it saw every change made before the call.
func (h *harness) polled(id string) {
	h.t.Helper()
	since := time.Now()
	eventually(h.t, "a poll after "+since.Format(time.StampMicro), func() bool { return h.get(id).LastPollAt.After(since) })
}

func (h *harness) post(path string, header http.Header, body string) (int, map[string]any) {
	h.t.Helper()
	req, _ := http.NewRequest("POST", h.base+path, strings.NewReader(body))
	req.Header = header
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		h.t.Fatal(err)
	}
	defer resp.Body.Close()
	var out map[string]any
	json.NewDecoder(resp.Body).Decode(&out)
	return resp.StatusCode, out
}

func (h *harness) hasPoller(id string) bool {
	h.d.mu.Lock()
	defer h.d.mu.Unlock()
	return h.d.pollers[id] != nil
}

func summaries(events []api.Event) []string {
	var out []string
	for _, e := range events {
		out = append(out, e.Kind+": "+e.Summary)
	}
	return out
}

func wantEvents(t *testing.T, got []api.Event, want ...string) {
	t.Helper()
	if g := summaries(got); strings.Join(g, "\n") != strings.Join(want, "\n") {
		t.Fatalf("events:\n%s\nwant:\n%s", strings.Join(g, "\n"), strings.Join(want, "\n"))
	}
}

func TestForkPRWatch(t *testing.T) {
	t.Parallel()
	gh := fakegithub.New()
	defer gh.Close()
	gh.SetPR("acme/app#7", func(p *fakegithub.PR) { p.HeadSHA = "a1" })
	agent := newWakeRecorder(t)
	h := start(t, fmt.Sprintf(`
github_api_url: %s
targets:
  agent: {type: webhook, url: %s}
defaults:
  github.pr:
    max_noisy_wakes: 2
    ignore:
      - field: comments
        match:
          author: {regex: '\[bot\]$'}
          body: {regex: '(?i)review (triggered|in progress)'}
`, gh.URL, agent.srv.URL))

	watch := h.watch(api.WatchSpec{
		Kind: "github.pr", Ref: "acme/app#7", Target: "agent", Interval: "20ms", OnceDone: true,
		Args: map[string]string{"session": "s-1"},
	})
	subject := "github.pr:acme/app#7"
	if watch.Subject != subject {
		t.Fatalf("subject = %q", watch.Subject)
	}

	h.polled(watch.ID)
	h.polled(watch.ID)
	if n := gh.NotModified(); n == 0 {
		t.Fatal("unchanged polls got no 304s")
	}
	if ev := h.events(subject); len(ev) != 0 {
		t.Fatalf("baseline polls woke: %v", summaries(ev))
	}

	gh.SetPR("acme/app#7", func(p *fakegithub.PR) {
		p.WorkflowRuns = []fakegithub.Check{{Name: "CI", Status: "completed", Conclusion: "action_required"}}
	})
	h.polled(watch.ID)
	gh.SetPR("acme/app#7", func(p *fakegithub.PR) {
		p.Comments = append(p.Comments, fakegithub.Comment{ID: 1, User: "coderabbitai[bot]", Body: "Review triggered."})
	})
	h.polled(watch.ID)
	for i := range 5 {
		gh.SetPR("acme/app#7", func(p *fakegithub.PR) {
			p.Comments = append(p.Comments, fakegithub.Comment{ID: int64(10 + i), User: "maintainer", Body: fmt.Sprintf("nit %d", i)})
		})
		h.polled(watch.ID)
	}
	gh.SetPR("acme/app#7", func(p *fakegithub.PR) {
		p.HeadSHA = "b2"
		p.WorkflowRuns = []fakegithub.Check{{Name: "CI", Status: "completed", Conclusion: "success"}}
	})
	h.polled(watch.ID)
	gh.SetPR("acme/app#7", func(p *fakegithub.PR) {
		p.Comments = append(p.Comments, fakegithub.Comment{ID: 99, User: "maintainer", Body: "lgtm"})
	})
	h.polled(watch.ID)
	gh.SetPR("acme/app#7", func(p *fakegithub.PR) { p.State, p.Merged = "closed", true })
	eventually(t, "the watch to complete", func() bool { return h.get(watch.ID).Status == "completed" })

	want := []string{
		"substantive: github.pr:acme/app#7: checks changed (+workflow:CI), checks_state none -> action_required",
		"noisy: github.pr:acme/app#7: comments changed (noisy wake 1)",
		"noisy: github.pr:acme/app#7: comments changed (noisy wake 2)",
		"substantive: github.pr:acme/app#7: checks changed (~workflow:CI), checks_state action_required -> success, head_sha a1 -> b2",
		"noisy: github.pr:acme/app#7: comments changed (noisy wake 1)",
		"substantive: github.pr:acme/app#7: state open -> merged (completed)",
	}
	wantEvents(t, h.events(subject), want...)

	eventually(t, "every wake delivered", func() bool { return len(agent.got()) == len(want) })
	last := agent.got()[len(want)-1]
	if !last.Completed || last.Args["session"] != "s-1" || last.WatchID != watch.ID || last.State["state"] != "merged" {
		t.Fatalf("final wake = %+v", last)
	}

	fetches := gh.PullFetches()
	time.Sleep(100 * time.Millisecond)
	if gh.PullFetches() != fetches {
		t.Fatal("a completed watch kept polling")
	}
	if h.hasPoller(watch.ID) {
		t.Fatal("a completed watch kept its poll cache")
	}
}

func TestOnceDoneOnAnAlreadyMergedPRWakes(t *testing.T) {
	t.Parallel()
	gh := fakegithub.New()
	defer gh.Close()
	gh.SetPR("acme/app#8", func(p *fakegithub.PR) { p.HeadSHA, p.State, p.Merged = "a1", "closed", true })
	agent := newWakeRecorder(t)
	h := start(t, fmt.Sprintf("github_api_url: %s\ntargets:\n  agent: {type: webhook, url: %s}\n", gh.URL, agent.srv.URL))

	w := h.watch(api.WatchSpec{Kind: "github.pr", Ref: "acme/app#8", Target: "agent", Interval: "20ms", OnceDone: true})
	eventually(t, "the watch to complete", func() bool { return h.get(w.ID).Status == "completed" })
	eventually(t, "a wake", func() bool { return len(agent.got()) == 1 })
	if wake := agent.got()[0]; !wake.Completed || wake.Summary != "github.pr:acme/app#8: first observation (completed)" {
		t.Fatalf("wake = %+v", wake)
	}
}

// Individual checks finishing while the rollup stays pending must not wake,
// nor spend the noisy budget that comments get.
func TestPRCheckDetailsDoNotSpendTheCommentBudget(t *testing.T) {
	t.Parallel()
	gh := fakegithub.New()
	defer gh.Close()
	pending := func(n int) []fakegithub.Check {
		var out []fakegithub.Check
		for i := range n {
			out = append(out, fakegithub.Check{Name: fmt.Sprintf("job-%d", i), Status: "in_progress"})
		}
		return out
	}
	gh.SetPR("acme/app#9", func(p *fakegithub.PR) { p.HeadSHA, p.CheckRuns = "a1", pending(4) })
	h := start(t, fmt.Sprintf("github_api_url: %s\ntargets:\n  a: {type: exec, command: [\"true\"]}\n", gh.URL))
	w := h.watch(api.WatchSpec{Kind: "github.pr", Ref: "acme/app#9", Target: "a", Interval: "20ms"})
	h.polled(w.ID)

	for i := range 3 {
		gh.SetPR("acme/app#9", func(p *fakegithub.PR) {
			p.CheckRuns[i] = fakegithub.Check{Name: p.CheckRuns[i].Name, Status: "completed", Conclusion: "success"}
		})
		h.polled(w.ID)
	}
	for i := range 3 {
		gh.SetPR("acme/app#9", func(p *fakegithub.PR) {
			p.Comments = append(p.Comments, fakegithub.Comment{ID: int64(i + 1), User: "human", Body: "q"})
		})
		h.polled(w.ID)
	}
	wantEvents(t, h.events("github.pr:acme/app#9"),
		"noisy: github.pr:acme/app#9: comments changed (noisy wake 1)",
		"noisy: github.pr:acme/app#9: comments changed (noisy wake 2)",
		"noisy: github.pr:acme/app#9: comments changed (noisy wake 3)",
	)
}

// A poll that fails part way must not cache what it read, or the next poll
// sees 304s and never reports the change.
func TestFailedPollStillReportsTheChangeLater(t *testing.T) {
	t.Parallel()
	gh := fakegithub.New()
	defer gh.Close()
	gh.SetPR("acme/app#10", func(p *fakegithub.PR) { p.HeadSHA = "a1" })
	h := start(t, fmt.Sprintf("github_api_url: %s\ntargets:\n  a: {type: exec, command: [\"true\"]}\n", gh.URL))
	w := h.watch(api.WatchSpec{Kind: "github.pr", Ref: "acme/app#10", Target: "a", Interval: "20ms"})
	h.polled(w.ID)

	gh.Fail("/comments")
	gh.SetPR("acme/app#10", func(p *fakegithub.PR) {
		p.CheckRuns = []fakegithub.Check{{Name: "test", Status: "completed", Conclusion: "failure"}}
	})
	eventually(t, "a failed poll", func() bool { return h.get(w.ID).LastError != "" })
	gh.Fail("")
	eventually(t, "the check failure to wake", func() bool { return len(h.events("github.pr:acme/app#10")) == 1 })
	wantEvents(t, h.events("github.pr:acme/app#10"), "substantive: github.pr:acme/app#10: checks changed (+test), checks_state none -> failure")
}

// While GitHub recomputes mergeability it says "unknown". The last known
// value holds, and the pull request keeps answering 304.
func TestUnknownMergeableStateHoldsAndStaysCached(t *testing.T) {
	t.Parallel()
	gh := fakegithub.New()
	defer gh.Close()
	gh.SetPR("acme/app#11", func(p *fakegithub.PR) { p.HeadSHA = "a1" })
	h := start(t, fmt.Sprintf("github_api_url: %s\ntargets:\n  a: {type: exec, command: [\"true\"]}\n", gh.URL))
	w := h.watch(api.WatchSpec{Kind: "github.pr", Ref: "acme/app#11", Target: "a", Interval: "20ms"})
	h.polled(w.ID)

	gh.SetPR("acme/app#11", func(p *fakegithub.PR) { p.HeadSHA, p.MergeableState = "b2", "unknown" })
	h.polled(w.ID)
	cached := gh.PullNotModified()
	h.polled(w.ID)
	h.polled(w.ID)
	if gh.PullNotModified() == cached {
		t.Fatal("while mergeability was unknown the pull request never answered 304")
	}
	gh.SetPR("acme/app#11", func(p *fakegithub.PR) { p.MergeableState = "clean" })
	h.polled(w.ID)
	gh.SetPR("acme/app#11", func(p *fakegithub.PR) { p.MergeableState = "dirty" })
	h.polled(w.ID)
	wantEvents(t, h.events("github.pr:acme/app#11"),
		"substantive: github.pr:acme/app#11: head_sha a1 -> b2",
		"substantive: github.pr:acme/app#11: mergeable_state clean -> dirty",
	)
}

func TestAPIWatchHeadersAreSentAsWritten(t *testing.T) {
	t.Setenv("SECRET_TOKEN", "hunter2")
	var mu sync.Mutex
	got := map[string]string{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		got[r.URL.Path] = r.Header.Get("X-Token")
		mu.Unlock()
		w.Write([]byte(`{"s":"ok"}`))
	}))
	defer srv.Close()
	h := start(t, fmt.Sprintf(`
targets:
  a: {type: exec, command: ["true"]}
watches:
  - {id: from-config, kind: http.json, ref: %s/config, fields: {s: s}, target: a, interval: 20ms, headers: {X-Token: "${SECRET_TOKEN}"}}
`, srv.URL))
	w := h.watch(api.WatchSpec{Kind: "http.json", Ref: srv.URL + "/api?key=s1gned", Fields: map[string]string{"s": "s"}, Target: "a", Interval: "20ms",
		Headers: map[string]string{"X-Token": "${SECRET_TOKEN}"}})
	if w.Subject != "http.json:"+srv.URL+"/api?redacted" {
		t.Fatalf("subject %q carries the URL's query", w.Subject)
	}
	eventually(t, "both watches polled", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(got) == 2
	})
	mu.Lock()
	defer mu.Unlock()
	if got["/api"] != "${SECRET_TOKEN}" {
		t.Fatalf("an API watch sent the daemon's $SECRET_TOKEN: X-Token %q", got["/api"])
	}
	if got["/config"] != "hunter2" {
		t.Fatalf("a config watch did not expand its header: X-Token %q", got["/config"])
	}
	stored, err := h.d.store.Watch(context.Background(), "from-config")
	if err != nil {
		t.Fatal(err)
	}
	var storedSpec api.WatchSpec
	if err := json.Unmarshal(stored.Spec, &storedSpec); err != nil {
		t.Fatal(err)
	}
	if storedSpec.Headers["X-Token"] != "${SECRET_TOKEN}" {
		t.Fatalf("config watch stored expanded header in SQLite: %q", storedSpec.Headers["X-Token"])
	}
	if got := h.get("from-config").Spec.Headers["X-Token"]; got != "[redacted]" {
		t.Fatalf("GET /api/v1/watches/from-config exposed header: %q, want [redacted]", got)
	}
}

func TestAPIWatchMasksHTTPJSONCredentials(t *testing.T) {
	t.Setenv("ROUSE_TOKEN", "api-tok")
	type seenReq struct {
		auth, apiKey, query string
		user, pass          string
		hasBasic            bool
	}
	var mu sync.Mutex
	seen := map[string]seenReq{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		u, p, ok := r.BasicAuth()
		mu.Lock()
		seen[r.URL.Path] = seenReq{
			auth:     r.Header.Get("Authorization"),
			apiKey:   r.Header.Get("X-Api-Key"),
			query:    r.URL.RawQuery,
			user:     u,
			pass:     p,
			hasBasic: ok,
		}
		mu.Unlock()
		w.Write([]byte(`{"s":"ok"}`))
	}))
	defer srv.Close()

	withCreds := func(path string) string {
		u, err := url.Parse(srv.URL)
		if err != nil {
			t.Fatal(err)
		}
		u.User = url.UserPassword("user", "pass")
		u.Path = path
		u.RawQuery = "sig=topsecret&mode=fast"
		return u.String()
	}

	h := start(t, "targets:\n  a: {type: exec, command: [\"true\"]}\n")
	rawAPI := func(method, path string, body any) (int, []byte) {
		t.Helper()
		var r io.Reader
		if body != nil {
			b, err := json.Marshal(body)
			if err != nil {
				t.Fatal(err)
			}
			r = bytes.NewReader(b)
		}
		req, err := http.NewRequest(method, h.base+path, r)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer api-tok")
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		data, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatal(err)
		}
		return resp.StatusCode, data
	}

	// Watch with URL userinfo, query string, Authorization, and X-Api-Key headers.
	code, postBody := rawAPI("POST", "/api/v1/watches", api.WatchSpec{
		Kind:     "http.json",
		Ref:      withCreds("/path"),
		Fields:   map[string]string{"s": "s"},
		Target:   "a",
		Interval: "20ms",
		Headers:  map[string]string{"Authorization": "Bearer hunter2", "X-Api-Key": "secret123"},
	})
	if code != http.StatusCreated {
		t.Fatalf("POST /api/v1/watches: status %d body %s", code, postBody)
	}
	var created api.Watch
	if err := json.Unmarshal(postBody, &created); err != nil {
		t.Fatal(err)
	}

	// Second watch without Authorization header so net/http sends URL userinfo as Basic Auth.
	code, basicPostBody := rawAPI("POST", "/api/v1/watches", api.WatchSpec{
		Kind:     "http.json",
		Ref:      withCreds("/basic"),
		Fields:   map[string]string{"s": "s"},
		Target:   "a",
		Interval: "20ms",
		Headers:  map[string]string{"X-Api-Key": "secret123"},
	})
	if code != http.StatusCreated {
		t.Fatalf("POST /api/v1/watches (basic): status %d body %s", code, basicPostBody)
	}

	code, listBody := rawAPI("GET", "/api/v1/watches", nil)
	if code != http.StatusOK {
		t.Fatalf("GET /api/v1/watches: status %d body %s", code, listBody)
	}
	code, getBody := rawAPI("GET", "/api/v1/watches/"+created.ID, nil)
	if code != http.StatusOK {
		t.Fatalf("GET /api/v1/watches/{id}: status %d body %s", code, getBody)
	}

	leaks := []string{"user:pass", "user@", "pass", "topsecret", "hunter2", "secret123"}
	for name, payload := range map[string][]byte{
		"POST /api/v1/watches":       postBody,
		"POST /api/v1/watches basic": basicPostBody,
		"GET /api/v1/watches":        listBody,
		"GET /api/v1/watches/{id}":   getBody,
	} {
		for _, secret := range leaks {
			if bytes.Contains(payload, []byte(secret)) {
				t.Errorf("%s leaked %q in response: %s", name, secret, payload)
			}
		}
	}

	checkWatch := func(label string, w api.Watch) {
		t.Helper()
		if wantRef := srv.URL + "/path?sig=[redacted]&mode=fast"; w.Spec.Ref != wantRef {
			t.Errorf("%s: spec.ref = %q, want %q", label, w.Spec.Ref, wantRef)
		}
		if want := "http.json:" + srv.URL + "/path?redacted"; w.Subject != want {
			t.Errorf("%s: subject = %q, want %q", label, w.Subject, want)
		}
		if len(w.Spec.Headers) != 2 || w.Spec.Headers["Authorization"] != "[redacted]" || w.Spec.Headers["X-Api-Key"] != "[redacted]" {
			t.Errorf("%s: spec.headers = %v, want Authorization and X-Api-Key masked to [redacted]", label, w.Spec.Headers)
		}
	}
	checkWatch("POST /api/v1/watches", created)

	var gotOne api.Watch
	if err := json.Unmarshal(getBody, &gotOne); err != nil {
		t.Fatal(err)
	}
	checkWatch("GET /api/v1/watches/{id}", gotOne)

	var listed []api.Watch
	if err := json.Unmarshal(listBody, &listed); err != nil {
		t.Fatal(err)
	}
	var found bool
	for _, w := range listed {
		if w.ID == created.ID {
			checkWatch("GET /api/v1/watches", w)
			found = true
		}
	}
	if !found {
		t.Fatalf("GET /api/v1/watches did not include %s", created.ID)
	}

	eventually(t, "both watches polled upstream", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(seen) == 2
	})
	mu.Lock()
	defer mu.Unlock()
	if got := seen["/path"]; got.auth != "Bearer hunter2" || got.apiKey != "secret123" || got.query != "sig=topsecret&mode=fast" {
		t.Fatalf("upstream /path received %+v, want real Bearer auth, X-Api-Key, and query", got)
	}
	if got := seen["/basic"]; !got.hasBasic || got.user != "user" || got.pass != "pass" || got.apiKey != "secret123" || got.query != "sig=topsecret&mode=fast" {
		t.Fatalf("upstream /basic received %+v, want real Basic auth user:pass, X-Api-Key, and query", got)
	}
}

func TestConfigWatchMasksHTTPJSONHeadersAndSurvivesRestart(t *testing.T) {
	t.Setenv("WATCH_SECRET", "s3cr3t-val")
	var mu sync.Mutex
	status := "ready"
	var lastAuth, lastQuery string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		lastAuth = r.Header.Get("Authorization")
		lastQuery = r.URL.RawQuery
		s := status
		mu.Unlock()
		fmt.Fprintf(w, `{"status":%q}`, s)
	}))
	defer srv.Close()

	cfg := fmt.Sprintf(`
targets:
  a: {type: exec, command: ["true"]}
watches:
  - id: cfg-http
    kind: http.json
    ref: %s/status?token=qsecret
    fields: {status: status}
    target: a
    interval: 20ms
    headers: {Authorization: "Bearer ${WATCH_SECRET}"}
`, srv.URL)

	checkListMasked := func(h *harness) api.Watch {
		t.Helper()
		ws, err := h.client.WatchesFiltered(context.Background(), api.WatchListOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if len(ws) != 1 || ws[0].ID != "cfg-http" {
			t.Fatalf("GET /api/v1/watches = %+v, want single cfg-http watch", ws)
		}
		w := ws[0]
		if wantRef := srv.URL + "/status?token=[redacted]"; w.Spec.Ref != wantRef {
			t.Fatalf("spec.ref = %q, want %q", w.Spec.Ref, wantRef)
		}
		if len(w.Spec.Headers) != 1 || w.Spec.Headers["Authorization"] != "[redacted]" {
			t.Fatalf("spec.headers = %v, want Authorization=[redacted]", w.Spec.Headers)
		}
		raw, err := json.Marshal(ws)
		if err != nil {
			t.Fatal(err)
		}
		for _, secret := range []string{"s3cr3t-val", "WATCH_SECRET", "qsecret"} {
			if bytes.Contains(raw, []byte(secret)) {
				t.Fatalf("GET /api/v1/watches leaked %q: %s", secret, raw)
			}
		}
		return w
	}

	dir := t.TempDir()
	h := startIn(t, dir, cfg, quiet())
	h.polled("cfg-http")
	before := checkListMasked(h)
	mu.Lock()
	if lastAuth != "Bearer s3cr3t-val" || lastQuery != "token=qsecret" {
		mu.Unlock()
		t.Fatalf("before restart: upstream got auth=%q query=%q", lastAuth, lastQuery)
	}
	lastAuth, lastQuery = "", ""
	mu.Unlock()
	h.stop()

	// Restart with identical config: Reconcile must keep the watch and its snapshot.
	h = startIn(t, dir, cfg, quiet())
	after := checkListMasked(h)
	if after.LastPollAt.IsZero() || after.LastPollAt.Before(before.LastPollAt) {
		t.Fatalf("restart spuriously reset watch: before LastPollAt=%v, after=%v", before.LastPollAt, after.LastPollAt)
	}

	mu.Lock()
	status = "updated"
	mu.Unlock()
	h.polled("cfg-http")

	mu.Lock()
	if lastAuth != "Bearer s3cr3t-val" || lastQuery != "token=qsecret" {
		mu.Unlock()
		t.Fatalf("after restart: upstream got auth=%q query=%q", lastAuth, lastQuery)
	}
	mu.Unlock()

	wantEvents(t, h.events(after.Subject), "substantive: "+after.Subject+": status ready -> updated")
}

func TestWatchMissingATargetArgIsRejected(t *testing.T) {
	t.Parallel()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.Write([]byte(`{"s":"ok"}`)) }))
	defer srv.Close()
	h := start(t, "targets:\n  orca: {type: exec, command: [\"true\", --to, \"{{.Args.to}}\"]}\n")
	spec := api.WatchSpec{Kind: "http.json", Ref: srv.URL + "/x", Fields: map[string]string{"s": "s"}, Target: "orca"}
	_, err := h.client.AddWatch(context.Background(), spec, api.AddWatchOptions{})
	var apiErr *api.APIError
	if !errors.As(err, &apiErr) || apiErr.Code != http.StatusBadRequest || !strings.Contains(apiErr.Message, `"to"`) {
		t.Fatalf("watch without --arg to: err = %v, want 400 naming to", err)
	}
	spec.Args = map[string]string{"to": "bot:x"}
	if _, err := h.client.AddWatch(context.Background(), spec, api.AddWatchOptions{}); err != nil {
		t.Fatalf("watch with its arg: %v", err)
	}
}

// A webhook that nudges a watch mid-poll gets a fresh poll right after, not
// a full interval later.
func TestFoldDuringAPollPollsAgain(t *testing.T) {
	t.Parallel()
	var state atomic.Value
	state.Store("A")
	arrived, release := make(chan struct{}, 10), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	var first atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s := state.Load().(string)
		arrived <- struct{}{}
		if first.CompareAndSwap(false, true) {
			<-release
		}
		fmt.Fprintf(w, `{"s":%q}`, s)
	}))
	defer srv.Close()
	defer unblock()
	h := start(t, `
targets:
  a: {type: exec, command: ["true"]}
routes:
  - {name: nudge, auth: {type: none}, subject: "{{.subject}}", fields: {x: x}, targets: [a], fold: true}
`)
	w := h.watchNoVerify(api.WatchSpec{Kind: "http.json", Ref: srv.URL, Fields: map[string]string{"s": "s"}, Target: "a", Interval: "1h"})
	<-arrived
	state.Store("B")
	if code, out := h.post("/hooks/nudge", http.Header{}, fmt.Sprintf(`{"subject":%q}`, w.Subject)); code != http.StatusAccepted || out["nudged"] != 1.0 {
		t.Fatalf("nudge: %d %v", code, out)
	}
	unblock()
	eventually(t, "the change seen by a second poll", func() bool { return len(h.events(w.Subject)) == 1 })
	wantEvents(t, h.events(w.Subject), "substantive: "+w.Subject+": s A -> B")
}

func TestDeletedWatchDropsItsPoller(t *testing.T) {
	t.Parallel()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.Write([]byte(`{"s":1}`)) }))
	defer srv.Close()
	h := start(t, "targets:\n  a: {type: exec, command: [\"true\"]}\n")
	w := h.watch(api.WatchSpec{Kind: "http.json", Ref: srv.URL, Fields: map[string]string{"s": "s"}, Target: "a", Interval: "20ms"})
	h.polled(w.ID)
	if err := h.client.DeleteWatch(context.Background(), w.ID); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the deleted watch to drop its poll cache", func() bool { return !h.hasPoller(w.ID) })
}

// An unwatch can land between a watch's registration and the moment the daemon
// files its poller. Holding d.mu pins that window; the test then takes the two
// steps of apiDeleteWatch.
func TestUnwatchRacingRegistrationLeavesNoPoller(t *testing.T) {
	t.Parallel()
	h := start(t, "targets:\n  a: {type: exec, command: [\"true\"]}\n")
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h.d.mu.Lock() // The baseline probe pins the window.
		w.Write([]byte(`{"s":1}`))
	}))
	defer srv.Close()
	type result struct {
		watch api.Watch
		err   error
	}
	added := make(chan result, 1)
	go func() {
		w, err := h.client.AddWatch(context.Background(), api.WatchSpec{Kind: "http.json", Ref: srv.URL, Fields: map[string]string{"s": "s"}, Target: "a", Interval: "1h"}, api.AddWatchOptions{})
		added <- result{w, err}
	}()
	var id string
	eventually(t, "the registration to commit", func() bool {
		ws, err := h.d.store.WatchesFiltered(context.Background(), "", store.Active)
		if err != nil || len(ws) == 0 {
			return false
		}
		id = ws[0].ID
		return true
	})
	if err := h.d.store.DeleteWatch(context.Background(), id); err != nil {
		t.Fatal(err)
	}
	h.d.dropPollerLocked(id)
	h.d.mu.Unlock()
	if got := <-added; got.err != nil || got.watch.ID != id {
		t.Errorf("registering a watch unwatched right after = %+v, %v; want %s", got.watch, got.err, id)
	}
	if h.hasPoller(id) {
		t.Fatal("the poller outlives its unwatched registration")
	}
}

func hmacHeader(secret, delivery, body string) http.Header {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(body))
	return http.Header{
		"Content-Type":        {"application/json"},
		"X-Lookout-Delivery":  {delivery},
		"X-Lookout-Signature": {"sha256=" + hex.EncodeToString(mac.Sum(nil))},
	}
}

func TestAlertRoute(t *testing.T) {
	t.Setenv("LOOKOUT_SECRET", "hook-secret")
	bot := newWakeRecorder(t)
	h := start(t, fmt.Sprintf(`
targets:
  bot: {type: webhook, url: %s}
routes:
  - name: lookout
    auth: {type: hmac-sha256, header: X-Lookout-Signature, prefix: "sha256=", secret_env: LOOKOUT_SECRET}
    delivery_header: X-Lookout-Delivery
    subject: "{{.rule}}:{{.subject}}"
    fields: {status: status, value: value}
    targets: [bot]
    policy:
      noisy: [value]
      max_noisy_wakes: 0
      emit_when: {status: {in: [firing, resolved]}}
`, bot.srv.URL))

	alert := func(status string, value float64) string {
		return fmt.Sprintf(`{"rule":"high-cpu","subject":"web-1","status":%q,"value":%v}`, status, value)
	}
	send := func(delivery, body string) (int, map[string]any) {
		return h.post("/hooks/lookout", hmacHeader("hook-secret", delivery, body), body)
	}

	if code, out := send("d1", alert("firing", 93)); code != http.StatusAccepted || out["transitions"] != 1.0 {
		t.Fatalf("firing: %d %v", code, out)
	}
	if code, out := send("d1", alert("firing", 93)); code != http.StatusOK || out["duplicate"] != true {
		t.Fatalf("replayed delivery: %d %v", code, out)
	}
	if code, out := send("d2", alert("firing", 97)); code != http.StatusAccepted || out["transitions"] != 0.0 {
		t.Fatalf("reminder: %d %v", code, out)
	}
	if code, _ := h.post("/hooks/lookout", hmacHeader("wrong-secret", "d3", alert("resolved", 0)), alert("resolved", 0)); code != http.StatusUnauthorized {
		t.Fatalf("forged delivery: %d", code)
	}
	if code, out := send("d3", alert("resolved", 0)); code != http.StatusAccepted || out["transitions"] != 1.0 {
		t.Fatalf("resolved: %d %v", code, out)
	}

	eventually(t, "two wakes", func() bool { return len(bot.got()) == 2 })
	wakes := bot.got()
	if wakes[0].Summary != "high-cpu:web-1: first observation" || wakes[1].Summary != "high-cpu:web-1: status firing -> resolved, value 97 -> 0" {
		t.Fatalf("wakes = %q, %q", wakes[0].Summary, wakes[1].Summary)
	}
	routes, err := h.client.Routes(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(routes) != 1 || routes[0].Deliveries != 3 || routes[0].Duplicates != 1 {
		t.Fatalf("routes = %+v", routes)
	}
}

// Without a delivery ID, identical payloads are separate occurrences: an
// alert that fires, resolves and fires again wakes three times.
func TestAlertFlapWithoutDeliveryIDsWakesEveryTime(t *testing.T) {
	t.Setenv("HOOK_TOKEN", "t0k")
	h := start(t, `
targets:
  a: {type: exec, command: ["true"]}
routes:
  - {name: alerts, auth: {type: bearer, secret_env: HOOK_TOKEN}, subject: "{{.rule}}", fields: {status: status}, targets: [a]}
`)
	for i, status := range []string{"firing", "resolved", "firing"} {
		code, out := h.post("/hooks/alerts", http.Header{"Authorization": {"Bearer t0k"}}, fmt.Sprintf(`{"rule":"cpu","status":%q}`, status))
		if code != http.StatusAccepted || out["transitions"] != 1.0 {
			t.Fatalf("delivery %d (%s): %d %v", i+1, status, code, out)
		}
	}
}

// An ID read from the signed payload dedupes even when the unsigned header
// that a replay could change differs.
func TestDeliveryFieldDedupesReplays(t *testing.T) {
	t.Setenv("LOOKOUT_SECRET", "hook-secret")
	h := start(t, `
targets:
  a: {type: exec, command: ["true"]}
routes:
  - name: lookout
    auth: {type: hmac-sha256, header: X-Lookout-Signature, prefix: "sha256=", secret_env: LOOKOUT_SECRET}
    delivery_field: id
    subject: "{{.rule}}"
    fields: {status: status}
    targets: [a]
`)
	body := `{"id":"evt-1","rule":"cpu","status":"firing"}`
	if code, out := h.post("/hooks/lookout", hmacHeader("hook-secret", "h1", body), body); code != http.StatusAccepted {
		t.Fatalf("first: %d %v", code, out)
	}
	if code, out := h.post("/hooks/lookout", hmacHeader("hook-secret", "h2", body), body); code != http.StatusOK || out["duplicate"] != true {
		t.Fatalf("replay under a new header id: %d %v", code, out)
	}
}

func TestBadCredentialsAreRefusedBeforeTheBody(t *testing.T) {
	t.Setenv("HOOK_TOKEN", "t0k")
	h := start(t, `
targets:
  a: {type: exec, command: ["true"]}
routes:
  - {name: hook, auth: {type: bearer, secret_env: HOOK_TOKEN}, subject: x, fields: {x: x}, targets: [a]}
`)
	conn, err := net.Dial("tcp", h.d.HTTPAddr())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	fmt.Fprint(conn, "POST /hooks/hook HTTP/1.1\r\nHost: rouse\r\nAuthorization: Bearer wrong\r\nContent-Length: 1000000\r\n\r\n{\"x\":")
	conn.SetReadDeadline(time.Now().Add(3 * time.Second))
	resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
	if err != nil {
		t.Fatalf("a bad token with a body still arriving got no answer: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("status %d, want 401", resp.StatusCode)
	}
}

func TestOfflineTargetGetsOneCoalescedWake(t *testing.T) {
	t.Setenv("DEPLOY_TOKEN", "t0k")
	laptop := newWakeRecorder(t)
	laptop.setDown(true)
	h := start(t, fmt.Sprintf(`
targets:
  laptop: {type: webhook, url: %s, coalesce: true}
routes:
  - name: deploys
    auth: {type: bearer, secret_env: DEPLOY_TOKEN}
    subject: "deploy:{{.service}}"
    fields: {version: version}
    targets: [laptop]
`, laptop.srv.URL))

	for _, v := range []string{"v1", "v2", "v3"} {
		body := fmt.Sprintf(`{"service":"api","version":%q}`, v)
		if code, out := h.post("/hooks/deploys", http.Header{"Authorization": {"Bearer t0k"}}, body); code != http.StatusAccepted {
			t.Fatalf("deploy %s: %d %v", v, code, out)
		}
	}
	eventually(t, "a failed attempt with the backlog queued", func() bool {
		rows, _, _ := h.client.OutboxPage(context.Background(), "pending", api.Page{})
		return len(rows) == 3 && rows[2].Attempts >= 1 && rows[2].LastError != ""
	})

	laptop.setDown(false)
	eventually(t, "the coalesced wake", func() bool { return len(laptop.got()) == 1 })
	eventually(t, "the backlog to be marked delivered", func() bool {
		rows, _, err := h.client.OutboxPage(context.Background(), "delivered", api.Page{})
		return err == nil && len(rows) == 3
	})
	time.Sleep(300 * time.Millisecond)
	wakes := laptop.got()
	if len(wakes) != 1 {
		t.Fatalf("got %d wakes, want 1", len(wakes))
	}
	if w := wakes[0]; w.Count != 3 || w.State["version"] != "v3" || len(w.Coalesced) != 2 {
		t.Fatalf("wake = %+v", w)
	}
	rows, _, err := h.client.OutboxPage(context.Background(), "delivered", api.Page{})
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 3 {
		t.Fatalf("%d rows delivered, want 3", len(rows))
	}
}

func TestAPIOverHTTPNeedsToken(t *testing.T) {
	t.Setenv("ROUSE_TOKEN", "")
	h := start(t, "targets:\n  a: {type: exec, command: [\"true\"]}\n")
	resp, err := http.Get(h.base + "/api/v1/status")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("API over HTTP without a configured token: %d, want 403", resp.StatusCode)
	}
	resp, _ = http.Get(h.base + "/healthz")
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if !bytes.Contains(body, []byte(`"ok":true`)) {
		t.Fatalf("healthz = %s", body)
	}
}

func TestAPIOverHTTPNeedsTheBearerScheme(t *testing.T) {
	t.Setenv("ROUSE_TOKEN", "s3cret")
	h := start(t, "targets:\n  a: {type: exec, command: [\"true\"]}\n")
	for auth, want := range map[string]int{"s3cret": http.StatusUnauthorized, "Bearer s3cret": http.StatusOK, "Bearer nope": http.StatusUnauthorized} {
		req, _ := http.NewRequest("GET", h.base+"/api/v1/status", nil)
		req.Header.Set("Authorization", auth)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != want {
			t.Errorf("Authorization %q: %d, want %d", auth, resp.StatusCode, want)
		}
	}
}

func testConfig(t *testing.T) Config {
	return Config{
		DB:         filepath.Join(t.TempDir(), "rouse.db"),
		UnixSocket: filepath.Join(shortSocketDir(t), "s"),
		Targets:    map[string]target.Config{"a": {Type: "exec", Command: []string{"true"}}},
	}
}

// A second `rouse serve` on a live daemon's database must fail before it
// prunes or rewrites anything the live one serves, also when it reaches the
// database through a symlink.
func TestSecondServeLeavesTheLiveDaemonAlone(t *testing.T) {
	t.Parallel()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.Write([]byte(`{"s":1}`)) }))
	defer srv.Close()
	h := start(t, fmt.Sprintf(`
targets:
  a: {type: exec, command: ["true"]}
watches:
  - {id: keep, kind: http.json, ref: %s, fields: {s: s}, target: a}
`, srv.URL))
	db := h.d.cfg.DB
	fileLink := filepath.Join(filepath.Dir(db), "link.db")
	dirLink := filepath.Join(t.TempDir(), "dir")
	if err := os.Symlink(db, fileLink); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Dir(db), dirLink); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{db, fileLink, filepath.Join(dirLink, "rouse.db")} {
		cfg := testConfig(t)
		cfg.DB = path
		d, err := New(cfg, quiet())
		if err == nil {
			d.Close()
		}
		if err == nil || !strings.Contains(err.Error(), "another rouse") {
			t.Errorf("second daemon on the live database as %s: err = %v", path, err)
		}
		if w := h.get("keep"); w.ID != "keep" || w.Status != "active" {
			t.Fatalf("after a second daemon on %s, the live daemon's config watch is gone: %+v", path, w)
		}
	}
}

// A database path that is a symlink to a database not created yet locks the
// same file as the path it points at, so a daemon on either one keeps a
// second daemon on the other away.
func TestSecondServeThroughADanglingSymlinkLeavesTheLiveDaemonAlone(t *testing.T) {
	t.Parallel()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.Write([]byte(`{"s":1}`)) }))
	defer srv.Close()
	cfg := fmt.Sprintf(`
targets:
  a: {type: exec, command: ["true"]}
watches:
  - {id: keep, kind: http.json, ref: %s, fields: {s: s}, target: a}
`, srv.URL)
	for name, link := range map[string]bool{"live daemon on the link": true, "live daemon on the target": false} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			live, other := filepath.Join(dir, "rouse.db"), filepath.Join(dir, "real.db")
			from, to := live, other
			if !link {
				from, to = other, live
			}
			if err := os.Symlink(to, from); err != nil {
				t.Fatal(err)
			}
			h := startIn(t, dir, cfg, quiet())
			second := testConfig(t)
			second.DB = other
			d, err := New(second, quiet())
			if err == nil {
				d.Close()
			}
			if err == nil || !strings.Contains(err.Error(), "another rouse") {
				t.Errorf("second daemon on %s while one serves %s: err = %v", other, live, err)
			}
			if w := h.get("keep"); w.ID != "keep" || w.Status != "active" {
				t.Fatalf("after a second daemon on %s, the live daemon's config watch is gone: %+v", other, w)
			}
		})
	}
}

// A config watch retargeted in its URL query alone keeps its redacted
// subject, but watches something else, so it starts over.
func TestConfigWatchRetargetedInItsQueryStartsOver(t *testing.T) {
	t.Parallel()
	var mu sync.Mutex
	builds := map[string]string{"17": "passed", "18": "building"}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		fmt.Fprintf(w, `{"status":%q}`, builds[r.URL.Query().Get("id")])
	}))
	defer srv.Close()
	config := func(build string) string {
		return fmt.Sprintf(`
targets:
  a: {type: exec, command: ["true"]}
watches:
  - id: build
    kind: http.json
    ref: %s/build?id=%s
    fields: {status: status}
    target: a
    interval: 20ms
    policy: {auto_complete: {status: {in: [passed]}}}
`, srv.URL, build)
	}
	dir := t.TempDir()
	h := startIn(t, dir, config("17"), quiet())
	eventually(t, "build 17 to complete", func() bool { return h.get("build").Status == "completed" })
	subject := h.get("build").Subject
	h.stop()

	h = startIn(t, dir, config("18"), quiet())
	if w := h.get("build"); w.Status != "active" || w.Subject != subject {
		t.Fatalf("retargeted from build 17 to build 18: status %s, subject %s, want active on %s", w.Status, w.Subject, subject)
	}
	h.polled("build")
	if w := h.get("build"); w.Status != "active" {
		t.Fatalf("build 18 is still building, but its first poll left the watch %s", w.Status)
	}
	mu.Lock()
	builds["18"] = "passed"
	mu.Unlock()
	eventually(t, "build 18 to complete", func() bool { return h.get("build").Status == "completed" })
	wantEvents(t, h.events(subject),
		"initial: "+subject+": first observation (completed)",
		"substantive: "+subject+": status building -> passed (completed)",
	)
}

// An upstream error that echoes the signed request URL must not put the
// signature into the stored error or the log, whether it quotes the URL
// whole, its bare query, or a relative link with "&" escaped for HTML.
func TestPollErrorEchoingTheURLHidesItsQuery(t *testing.T) {
	t.Parallel()
	for name, echo := range map[string]func(*http.Request) string{
		"absolute url and query": func(r *http.Request) string {
			return fmt.Sprintf("forbidden for http://%s%s (query %s)", r.Host, r.URL, r.URL.RawQuery)
		},
		"html relative link": func(r *http.Request) string {
			return fmt.Sprintf(`<a href="%s">forbidden</a>`, html.EscapeString(r.URL.RequestURI()))
		},
	} {
		t.Run(name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(http.StatusForbidden)
				io.WriteString(w, echo(r))
			}))
			defer srv.Close()
			var logs syncBuffer
			opts := quiet()
			opts.Log = slog.New(slog.NewTextHandler(&logs, nil))
			h := startIn(t, t.TempDir(), "targets:\n  a: {type: exec, command: [\"true\"]}\n", opts)
			w := h.watchNoVerify(api.WatchSpec{Kind: "http.json", Ref: srv.URL + "/status?id=1&sig=topsecret", Fields: map[string]string{"s": "s"}, Target: "a", Interval: "20ms"})
			eventually(t, "a failed poll", func() bool { return h.get(w.ID).LastError != "" })

			stored, err := h.d.store.Watch(context.Background(), w.ID)
			if err != nil {
				t.Fatal(err)
			}
			if !strings.Contains(stored.LastError, "403 ") || !strings.Contains(stored.LastError, "forbidden") || strings.Contains(stored.LastError, "topsecret") {
				t.Errorf("last_error in the database: %q", stored.LastError)
			}
			if log := logs.String(); !strings.Contains(log, "poll failed") || strings.Contains(log, "topsecret") {
				t.Errorf("log:\n%s", log)
			}
		})
	}
}

// A completion condition on a quiet field completes the watch with a wake,
// though a quiet change alone never wakes.
func TestCompleteWhenOnAQuietFieldWakes(t *testing.T) {
	t.Parallel()
	gh := fakegithub.New()
	defer gh.Close()
	gh.SetPR("acme/app#12", func(p *fakegithub.PR) {
		p.HeadSHA = "a1"
		p.CheckRuns = []fakegithub.Check{{Name: "lint", Status: "in_progress"}, {Name: "test", Status: "in_progress"}}
	})
	agent := newWakeRecorder(t)
	h := start(t, fmt.Sprintf("github_api_url: %s\ntargets:\n  agent: {type: webhook, url: %s}\n", gh.URL, agent.srv.URL))
	w := h.watch(api.WatchSpec{Kind: "github.pr", Ref: "acme/app#12", Target: "agent", Interval: "20ms",
		Policy: api.PolicySpec{AutoComplete: transition.Match{"checks.lint": {In: []string{"success"}}}}})
	h.polled(w.ID)

	gh.SetPR("acme/app#12", func(p *fakegithub.PR) {
		p.CheckRuns[0] = fakegithub.Check{Name: "lint", Status: "completed", Conclusion: "success"}
	})
	eventually(t, "the watch to complete", func() bool { return h.get(w.ID).Status == "completed" })
	wantEvents(t, h.events("github.pr:acme/app#12"), "substantive: github.pr:acme/app#12: checks changed (~lint) (completed)")
	eventually(t, "the completion wake", func() bool { return len(agent.got()) == 1 })
	if wake := agent.got()[0]; !wake.Completed || transition.String(wake.State["checks_state"]) != "pending" {
		t.Fatalf("wake = %+v", wake)
	}
}

// Making checks noisy on a pull request moves it out of the kind's quiet
// default instead of clashing with it. One policy naming a field both noisy
// and quiet is still an error.
func TestNoisyChecksOverrideTheQuietDefault(t *testing.T) {
	t.Parallel()
	gh := fakegithub.New()
	defer gh.Close()
	gh.SetPR("acme/app#13", func(p *fakegithub.PR) {
		p.HeadSHA = "a1"
		p.CheckRuns = []fakegithub.Check{{Name: "lint", Status: "in_progress"}, {Name: "test", Status: "in_progress"}}
	})
	h := start(t, fmt.Sprintf("github_api_url: %s\ntargets:\n  a: {type: exec, command: [\"true\"]}\n", gh.URL))
	spec := api.WatchSpec{Kind: "github.pr", Ref: "acme/app#13", Target: "a", Interval: "20ms", Policy: api.PolicySpec{Noisy: []string{"checks"}}}
	w, err := h.client.AddWatch(context.Background(), spec, api.AddWatchOptions{})
	if err != nil {
		t.Fatalf("noisy checks on a pull request: %v", err)
	}
	h.polled(w.ID)
	gh.SetPR("acme/app#13", func(p *fakegithub.PR) {
		p.CheckRuns[0] = fakegithub.Check{Name: "lint", Status: "completed", Conclusion: "success"}
	})
	h.polled(w.ID)
	wantEvents(t, h.events("github.pr:acme/app#13"), "noisy: github.pr:acme/app#13: checks changed (~lint) (noisy wake 1)")

	spec.Policy.Quiet = []string{"checks"}
	_, err = h.client.AddWatch(context.Background(), spec, api.AddWatchOptions{})
	var apiErr *api.APIError
	if !errors.As(err, &apiErr) || apiErr.Code != http.StatusBadRequest || !strings.Contains(apiErr.Message, "both noisy and quiet") {
		t.Fatalf("checks both noisy and quiet in one policy: err = %v, want 400", err)
	}
}

// An upstream pull_request_target workflow that fails on every fork PR pins
// checks_state to failure. Ignored by key, it drops out of checks and the
// rollup, so the real checks drive checks_state under the default quiet
// checks. A second watch with no quiet fields shows the ignored workflow
// changes nothing.
func TestIgnoredCheckDropsOutOfChecksState(t *testing.T) {
	t.Parallel()
	gh := fakegithub.New()
	defer gh.Close()
	ref, subject := "acme/app#14", "github.pr:acme/app#14"
	obsolete := fakegithub.Check{Name: "Clean obsolete PR work", Status: "completed", Conclusion: "startup_failure", WorkflowID: 1}
	ci := func(status, conclusion string) []fakegithub.Check {
		return []fakegithub.Check{
			{Name: "PR Checks", Status: status, Conclusion: conclusion, WorkflowID: 2},
			{Name: "Mobile Checks", Status: status, Conclusion: conclusion, WorkflowID: 3},
		}
	}
	gh.SetPR(ref, func(p *fakegithub.PR) {
		p.HeadSHA, p.WorkflowRuns = "a1", append(ci("completed", "action_required"), obsolete)
	})
	h := start(t, fmt.Sprintf("github_api_url: %s\ntargets:\n  a: {type: exec, command: [\"true\"]}\n", gh.URL))
	ignore := []transition.Filter{{Field: "checks", Match: transition.Match{"key": {Regex: "^workflow:Clean obsolete"}}}}
	def := h.watch(api.WatchSpec{Kind: "github.pr", Ref: ref, Target: "a", Interval: "20ms", Policy: api.PolicySpec{Ignore: ignore}})
	loud := h.watch(api.WatchSpec{Kind: "github.pr", Ref: ref, Target: "a", Interval: "20ms", Policy: api.PolicySpec{Ignore: ignore, Quiet: []string{}}})
	poll := func() { h.polled(def.ID); h.polled(loud.ID) }
	events := func(id string) []api.Event {
		return slices.DeleteFunc(h.events(subject), func(e api.Event) bool { return e.WatchID != id })
	}
	poll()

	gh.SetPR(ref, func(p *fakegithub.PR) { p.WorkflowRuns[2].Conclusion = "cancelled" })
	poll()
	gh.SetPR(ref, func(p *fakegithub.PR) {
		p.WorkflowRuns = append(p.WorkflowRuns, fakegithub.Check{Name: "Clean obsolete PR caches", Status: "completed", Conclusion: "startup_failure", WorkflowID: 4})
	})
	poll()
	if ev := h.events(subject); len(ev) != 0 {
		t.Fatalf("ignored workflows changed the watched state: %v", summaries(ev))
	}

	gh.SetPR(ref, func(p *fakegithub.PR) { p.WorkflowRuns = append(ci("completed", "success"), p.WorkflowRuns[2:]...) })
	poll()
	gh.SetPR(ref, func(p *fakegithub.PR) { p.HeadSHA, p.WorkflowRuns = "b2", append(ci("in_progress", ""), obsolete) })
	poll()
	gh.SetPR(ref, func(p *fakegithub.PR) {
		p.WorkflowRuns[0] = fakegithub.Check{Name: "PR Checks", Status: "completed", Conclusion: "success", WorkflowID: 2}
	})
	poll()
	gh.SetPR(ref, func(p *fakegithub.PR) {
		p.WorkflowRuns[1] = fakegithub.Check{Name: "Mobile Checks", Status: "completed", Conclusion: "success", WorkflowID: 3}
	})
	poll()
	wantEvents(t, events(def.ID),
		"substantive: "+subject+": checks changed (~workflow:Mobile Checks, ~workflow:PR Checks), checks_state action_required -> success",
		"substantive: "+subject+": checks changed (~workflow:Mobile Checks, ~workflow:PR Checks), checks_state success -> pending, head_sha a1 -> b2",
		"substantive: "+subject+": checks changed (~workflow:Mobile Checks), checks_state pending -> success",
	)
	wantEvents(t, events(loud.ID),
		"substantive: "+subject+": checks changed (~workflow:Mobile Checks, ~workflow:PR Checks), checks_state action_required -> success",
		"substantive: "+subject+": checks changed (~workflow:Mobile Checks, ~workflow:PR Checks), checks_state success -> pending, head_sha a1 -> b2",
		"substantive: "+subject+": checks changed (~workflow:PR Checks)",
		"substantive: "+subject+": checks changed (~workflow:Mobile Checks), checks_state pending -> success",
	)
}

// A config watch's new ignore filters apply on the next start: checks_state
// follows the checks they leave, down to "none" when they leave none.
func TestConfigIgnoreChangeRollsChecksStateUpAgain(t *testing.T) {
	t.Parallel()
	gh := fakegithub.New()
	defer gh.Close()
	gh.SetPR("acme/app#15", func(p *fakegithub.PR) {
		p.HeadSHA = "a1"
		p.WorkflowRuns = []fakegithub.Check{
			{Name: "Clean obsolete PR work", Status: "completed", Conclusion: "startup_failure"},
			{Name: "PR Checks", Status: "completed", Conclusion: "action_required"},
		}
	})
	dir := t.TempDir()
	var h *harness
	for _, policy := range []string{
		`{}`,
		`{ignore: [{field: checks, match: {key: {equals: "workflow:Clean obsolete PR work"}}}]}`,
		`{ignore: [{field: checks, match: {value: {in: [startup_failure, action_required]}}}]}`,
	} {
		if h != nil {
			h.stop()
		}
		h = startIn(t, dir, fmt.Sprintf(`
github_api_url: %s
targets:
  a: {type: exec, command: ["true"]}
watches:
  - {id: fork, kind: github.pr, ref: "acme/app#15", target: a, interval: 20ms, policy: %s}
`, gh.URL, policy), quiet())
		h.polled("fork")
	}
	wantEvents(t, h.events("github.pr:acme/app#15"),
		"substantive: github.pr:acme/app#15: checks changed (-workflow:Clean obsolete PR work), checks_state failure -> action_required",
		"substantive: github.pr:acme/app#15: checks changed (-workflow:PR Checks), checks_state action_required -> none",
	)
}

func TestListenNeverRemovesAFileThatIsNotASocket(t *testing.T) {
	t.Parallel()
	cfg := testConfig(t)
	if err := os.WriteFile(cfg.UnixSocket, []byte("precious"), 0o600); err != nil {
		t.Fatal(err)
	}
	d, err := New(cfg, quiet())
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	if err := d.Listen(); err == nil {
		t.Fatal("listened over a regular file")
	}
	if data, err := os.ReadFile(cfg.UnixSocket); err != nil || string(data) != "precious" {
		t.Fatalf("the file at unix_socket was removed or changed: %q %v", data, err)
	}
}

func TestNewRejectsBadConfig(t *testing.T) {
	t.Setenv("HOOK_TOKEN", "x")
	cases := map[string]func(*Config){
		"unknown defaults kind": func(c *Config) { c.Defaults = map[string]api.PolicySpec{"github.pull": {}} },
		"bad defaults policy":   func(c *Config) { c.Defaults = map[string]api.PolicySpec{"github.pr": {Cooldown: "soon"}} },
		"duplicate watch ids": func(c *Config) {
			w := api.WatchSpec{ID: "w", Kind: "github.pr", Ref: "a/b#1", Target: "a"}
			c.Watches = []api.WatchSpec{w, w}
		},
		"auth none on a public listener": func(c *Config) {
			c.Listen = "0.0.0.0:0"
			c.Routes = []RouteConfig{{Name: "r", Targets: []string{"a"}}}
			c.Routes[0].Auth.Type, c.Routes[0].Subject, c.Routes[0].Fields = "none", "x", map[string]string{"x": "x"}
		},
		"route missing a target arg": func(c *Config) {
			c.Targets["b"] = target.Config{Type: "exec", Command: []string{"true", "{{.Args.to}}"}}
			c.Routes = []RouteConfig{{Name: "r", Targets: []string{"b"}}}
			c.Routes[0].Auth.Type, c.Routes[0].Auth.SecretEnv, c.Routes[0].Subject, c.Routes[0].Fields = "bearer", "HOOK_TOKEN", "x", map[string]string{"x": "x"}
		},
		"github watch with fields": func(c *Config) {
			c.Watches = []api.WatchSpec{{ID: "w", Kind: "github.pr", Ref: "a/b#1", Target: "a", Fields: map[string]string{"x": "x"}}}
		},
		"repo watch with a number": func(c *Config) {
			c.Watches = []api.WatchSpec{{ID: "w", Kind: "github.repo", Ref: "a/b#1", Target: "a"}}
		},
		"repo watch with once_done": func(c *Config) {
			c.Watches = []api.WatchSpec{{ID: "w", Kind: "github.repo", Ref: "a/b", Target: "a", OnceDone: true}}
		},
		"target with unset url env": func(c *Config) {
			c.Targets["hook"] = target.Config{Type: "webhook", URL: "${UNSET_DAEMON_TARGET_URL}"}
		},
		"target with unset header env": func(c *Config) {
			c.Targets["hook"] = target.Config{Type: "webhook", URL: "http://127.0.0.1:1", Headers: map[string]string{"Authorization": "Bearer ${UNSET_DAEMON_TARGET_HDR}"}}
		},
		"config http watch with unset header env": func(c *Config) {
			c.Watches = []api.WatchSpec{{
				ID: "w", Kind: "http.json", Ref: "http://127.0.0.1:1/x", Fields: map[string]string{"s": "s"}, Target: "a",
				Headers: map[string]string{"Authorization": "Bearer ${UNSET_WATCH_HDR}"},
			}}
		},
		"http watch with reserved field prev": func(c *Config) {
			c.Watches = []api.WatchSpec{{ID: "w", Kind: "http.json", Ref: "http://127.0.0.1:1/x", Fields: map[string]string{"prev": "s"}, Target: "a"}}
		},
		"route with reserved field prev": func(c *Config) {
			c.Routes = []RouteConfig{{Name: "r", Targets: []string{"a"}}}
			c.Routes[0].Auth.Type, c.Routes[0].Subject, c.Routes[0].Fields = "none", "x", map[string]string{"prev": "x"}
		},
	}
	for name, edit := range cases {
		cfg := testConfig(t)
		edit(&cfg)
		if d, err := New(cfg, quiet()); err == nil {
			d.Close()
			t.Errorf("%s: accepted", name)
		}
	}
	// Verify unset config watch header names the missing variable.
	badHdr := testConfig(t)
	badHdr.Watches = []api.WatchSpec{{
		ID: "w", Kind: "http.json", Ref: "http://127.0.0.1:1/x", Fields: map[string]string{"s": "s"}, Target: "a",
		Headers: map[string]string{"X-Token": "${MISSING_WATCH_SECRET}"},
	}}
	if d, err := New(badHdr, quiet()); err == nil || !strings.Contains(err.Error(), "MISSING_WATCH_SECRET") {
		if d != nil {
			d.Close()
		}
		t.Fatalf("unset config watch header: err = %v, want error naming MISSING_WATCH_SECRET", err)
	}
	cfg := testConfig(t)
	cfg.Listen = "127.0.0.1:0"
	cfg.Routes = []RouteConfig{{Name: "r", Targets: []string{"a"}}}
	cfg.Routes[0].Auth.Type, cfg.Routes[0].Subject, cfg.Routes[0].Fields = "none", "x", map[string]string{"x": "x"}
	d, err := New(cfg, quiet())
	if err != nil {
		t.Fatalf("auth none on loopback: %v", err)
	}
	d.Close()
}

// repoState decodes the comments and reviews of a repository event's state.
type repoState struct {
	State struct {
		Comments []struct {
			ID           json.Number
			Kind         string
			Number       json.Number
			Author, Body string
			CreatedAt    string `json:"created_at"`
		}
		Reviews []struct {
			ID            json.Number
			Author, State string
		}
		Prs            map[string]struct{ Author string }
		Workflows      map[string]string
		WorkflowsState string `json:"workflows_state"`
	}
}

func repoEvent(t *testing.T, e api.Event) repoState {
	t.Helper()
	var s repoState
	if err := json.Unmarshal(e.Transition, &s); err != nil {
		t.Fatal(err)
	}
	return s
}

func startGitHub(t *testing.T, gh *fakegithub.Server) *harness {
	t.Helper()
	return start(t, fmt.Sprintf("github_api_url: %s\ntargets:\n  a: {type: exec, command: [\"true\"]}\n", gh.URL))
}

// A repository watch wakes substantively on what changes the work: a new
// issue or pull request, a push, a draft flip, a label, a close or a merge.
func TestRepoWatchWakesOnIssuesAndPullRequests(t *testing.T) {
	t.Parallel()
	gh := fakegithub.New()
	defer gh.Close()
	gh.SetRepo("acme/app", func(*fakegithub.Repo) {})
	gh.SetIssue("acme/app#1", func(i *fakegithub.Issue) { i.Title, i.User = "crash", "alice" })
	gh.SetPR("acme/app#2", func(p *fakegithub.PR) { p.Title, p.User, p.HeadSHA = "fix crash", "alice", "a1" })
	h := startGitHub(t, gh)
	w := h.watch(api.WatchSpec{Kind: "github.repo", Ref: "acme/app", Target: "a", Interval: "20ms"})
	subject := "github.repo:acme/app"
	if w.Subject != subject {
		t.Fatalf("subject = %q", w.Subject)
	}
	h.polled(w.ID)

	for _, change := range []func(){
		func() { gh.SetIssue("acme/app#3", func(i *fakegithub.Issue) { i.Title, i.User = "docs", "bob" }) },
		func() {
			gh.SetPR("acme/app#4", func(p *fakegithub.PR) { p.Title, p.User, p.HeadSHA = "bump lib", "dependabot[bot]", "d1" })
		},
		func() { gh.SetPR("acme/app#2", func(p *fakegithub.PR) { p.HeadSHA = "a2" }) },
		func() { gh.SetPR("acme/app#2", func(p *fakegithub.PR) { p.Draft = true }) },
		func() { gh.SetIssue("acme/app#1", func(i *fakegithub.Issue) { i.Labels = []string{"bug"} }) },
		func() { gh.SetIssue("acme/app#3", func(i *fakegithub.Issue) { i.State = "closed" }) },
		func() { gh.SetPR("acme/app#4", func(p *fakegithub.PR) { p.State, p.Merged = "closed", true }) },
	} {
		change()
		h.polled(w.ID)
	}
	events := h.events(subject)
	wantEvents(t, events,
		"substantive: github.repo:acme/app: issues changed (+#3)",
		"substantive: github.repo:acme/app: prs changed (+#4)",
		"substantive: github.repo:acme/app: prs changed (~#2)",
		"substantive: github.repo:acme/app: prs changed (~#2)",
		"substantive: github.repo:acme/app: issues changed (~#1)",
		"substantive: github.repo:acme/app: issues changed (-#3)",
		"substantive: github.repo:acme/app: prs changed (-#4)",
	)
	if pr := repoEvent(t, events[1]).State.Prs["#4"]; pr.Author != "dependabot[bot]" {
		t.Fatalf("the new pull request's wake carries %+v", pr)
	}
}

// An agent that ignores its own login never wakes on what it does itself:
// its comments, even 110 of them that push every other comment off GitHub's
// newest page, and its reviews. The state still holds the others' comments.
func TestRepoWatchNeverWakesOnAnIgnoredActor(t *testing.T) {
	t.Parallel()
	gh := fakegithub.New()
	defer gh.Close()
	gh.SetRepo("acme/app", func(*fakegithub.Repo) {})
	gh.SetIssue("acme/app#1", func(i *fakegithub.Issue) {
		i.Title, i.User = "tracking", "alice"
		for id := range int64(100) {
			i.Comments = append(i.Comments, fakegithub.Comment{ID: id + 1, User: "alice", Body: "note"})
		}
	})
	// Thirty open pull requests. Only #10 has a review from someone else.
	for n := 2; n <= 31; n++ {
		gh.SetPR(fmt.Sprintf("acme/app#%d", n), func(p *fakegithub.PR) {
			p.Title, p.User, p.HeadSHA = fmt.Sprintf("change %d", n), "alice", "s"
			if n == 10 {
				p.Reviews = []fakegithub.Comment{{ID: 1000, User: "bob", State: "CHANGES_REQUESTED", Body: "please split"}}
			}
		})
	}
	h := startGitHub(t, gh)
	me := "me"
	w := h.watch(api.WatchSpec{Kind: "github.repo", Ref: "acme/app", Target: "a", Interval: "20ms", Policy: api.PolicySpec{Ignore: []transition.Filter{
		{Field: "comments", Match: transition.Match{"author": {Equals: &me}}},
		{Field: "reviews", Match: transition.Match{"author": {Equals: &me}}},
	}}})
	subject := "github.repo:acme/app"
	h.polled(w.ID)

	id := int64(2000)
	for range 11 {
		gh.SetIssue("acme/app#1", func(i *fakegithub.Issue) {
			for range 10 {
				id++
				i.Comments = append(i.Comments, fakegithub.Comment{ID: id, User: me, Body: "triaged"})
			}
		})
		h.polled(w.ID)
	}
	for n := 2; n <= 6; n++ {
		gh.SetPR(fmt.Sprintf("acme/app#%d", n), func(p *fakegithub.PR) {
			p.Reviews = append(p.Reviews, fakegithub.Comment{ID: id + 1, User: me, State: "APPROVED", Body: "ship it"})
			p.Comments = append(p.Comments, fakegithub.Comment{ID: id + 2, User: me, Body: "merging after CI"})
			id += 2
		})
		h.polled(w.ID)
	}
	if ev := h.events(subject); len(ev) != 0 {
		t.Fatalf("the ignored actor woke the watch: %v", summaries(ev))
	}

	gh.SetIssue("acme/app#1", func(i *fakegithub.Issue) {
		i.Comments = append(i.Comments, fakegithub.Comment{ID: id + 1, User: "carol", Body: "any update?"})
	})
	h.polled(w.ID)
	events := h.events(subject)
	wantEvents(t, events, "noisy: github.repo:acme/app: comments changed (#1 by carol) (noisy wake 1)")
	state := repoEvent(t, events[0]).State
	var ids []string
	for _, c := range state.Comments {
		ids = append(ids, c.Author+":"+c.ID.String())
	}
	want := []string{fmt.Sprintf("carol:%d", id+1)}
	for n := 100; n > 0; n-- {
		want = append(want, fmt.Sprintf("alice:%d", n))
	}
	if strings.Join(ids, " ") != strings.Join(want, " ") {
		t.Fatalf("comments = %v\nwant       %v", ids, want)
	}
	if len(state.Reviews) != 1 || state.Reviews[0].Author != "bob" {
		t.Fatalf("reviews = %+v, want bob's review on #10 kept", state.Reviews)
	}
}

// Comments and reviews from others wake within the noisy budget, and a
// substantive change renews it.
func TestRepoCommentsAndReviewsSpendTheNoisyBudget(t *testing.T) {
	t.Parallel()
	gh := fakegithub.New()
	defer gh.Close()
	gh.SetRepo("acme/app", func(*fakegithub.Repo) {})
	gh.SetIssue("acme/app#1", func(i *fakegithub.Issue) { i.Title = "crash" })
	gh.SetPR("acme/app#2", func(p *fakegithub.PR) { p.Title, p.HeadSHA = "fix", "a1" })
	h := startGitHub(t, gh)
	w := h.watch(api.WatchSpec{Kind: "github.repo", Ref: "acme/app", Target: "a", Interval: "20ms", Policy: api.PolicySpec{MaxNoisyWakes: new(3)}})
	h.polled(w.ID)

	for i := range int64(4) {
		gh.SetIssue("acme/app#1", func(is *fakegithub.Issue) {
			is.Comments = append(is.Comments, fakegithub.Comment{ID: i + 1, User: "bob", Body: "me too"})
		})
		h.polled(w.ID)
	}
	gh.SetIssue("acme/app#3", func(i *fakegithub.Issue) { i.Title = "another" })
	h.polled(w.ID)
	gh.SetPR("acme/app#2", func(p *fakegithub.PR) {
		p.Reviews = []fakegithub.Comment{{ID: 50, User: "carol", State: "APPROVED"}}
	})
	h.polled(w.ID)
	gh.SetPR("acme/app#2", func(p *fakegithub.PR) {
		p.ReviewComments = []fakegithub.Comment{{ID: 60, User: "carol", Body: "nit: rename"}}
	})
	h.polled(w.ID)
	wantEvents(t, h.events("github.repo:acme/app"),
		"noisy: github.repo:acme/app: comments changed (#1 by bob) (noisy wake 1)",
		"noisy: github.repo:acme/app: comments changed (#1 by bob) (noisy wake 2)",
		"noisy: github.repo:acme/app: comments changed (#1 by bob) (noisy wake 3)",
		"substantive: github.repo:acme/app: issues changed (+#3)",
		"noisy: github.repo:acme/app: reviews changed (noisy wake 1)",
		"noisy: github.repo:acme/app: comments changed (#2 by carol) (noisy wake 2)",
	)
}

// workflows_state follows the default branch and releases. A run on another
// branch, a fork's pull request from a branch named like the default one,
// GitHub's own dynamic jobs, an ignored workflow, and a run in flight,
// cancelled by a newer push, skipped, waiting on a deployment approval, or
// re-run never move it.
func TestRepoWorkflowsState(t *testing.T) {
	t.Parallel()
	gh := fakegithub.New()
	defer gh.Close()
	gh.SetRepo("acme/app", func(r *fakegithub.Repo) {
		r.Runs = []fakegithub.Check{{Name: "CI", Status: "completed", Conclusion: "success", WorkflowID: 1, RunNumber: 1}}
	})
	h := startGitHub(t, gh)
	ignore := []transition.Filter{{Field: "workflows", Match: transition.Match{"key": {Regex: "^workflow:Flaky$"}}}}
	def := h.watch(api.WatchSpec{Kind: "github.repo", Ref: "acme/app", Target: "a", Interval: "20ms", Policy: api.PolicySpec{Ignore: ignore}})
	loud := h.watch(api.WatchSpec{Kind: "github.repo", Ref: "acme/app", Target: "a", Interval: "20ms"})
	subject := "github.repo:acme/app"
	events := func(id string) []api.Event {
		return slices.DeleteFunc(h.events(subject), func(e api.Event) bool { return e.WatchID != id })
	}
	run := func(c fakegithub.Check) {
		gh.SetRepo("acme/app", func(r *fakegithub.Repo) { r.Runs = append(r.Runs, c) })
		h.polled(def.ID)
		h.polled(loud.ID)
	}
	h.polled(def.ID)
	h.polled(loud.ID)

	run(fakegithub.Check{Name: "CI", Status: "completed", Conclusion: "failure", WorkflowID: 1, RunNumber: 2, HeadBranch: "feature"})
	run(fakegithub.Check{Name: "CI", Status: "completed", Conclusion: "failure", WorkflowID: 1, RunNumber: 3, HeadBranch: "main", Event: "pull_request"})
	run(fakegithub.Check{Name: "Flaky", Status: "completed", Conclusion: "failure", WorkflowID: 2, RunNumber: 1})
	run(fakegithub.Check{Name: "npm in / - Update #17", Status: "completed", Conclusion: "failure", WorkflowID: 9, RunNumber: 1, Event: "dynamic"})
	run(fakegithub.Check{Name: "CI", Status: "completed", Conclusion: "cancelled", WorkflowID: 1, RunNumber: 4})
	run(fakegithub.Check{Name: "CI", Status: "completed", Conclusion: "skipped", WorkflowID: 1, RunNumber: 5})
	run(fakegithub.Check{Name: "CI", Status: "in_progress", WorkflowID: 1, RunNumber: 6})
	if ev := events(def.ID); len(ev) != 0 {
		t.Fatalf("a feature branch, a fork's pull request, a dynamic job, an ignored workflow, or a run in flight, cancelled or skipped woke: %v", summaries(ev))
	}
	run(fakegithub.Check{Name: "CI", Status: "completed", Conclusion: "failure", WorkflowID: 1, RunNumber: 6})
	// The re-run replaces the failed run in GitHub's list, so the run before
	// it, which passed, is no news about the failure.
	run(fakegithub.Check{Name: "CI", Status: "queued", WorkflowID: 1, RunNumber: 6, RunAttempt: 2})
	if ev := events(def.ID); len(ev) != 1 {
		t.Fatalf("a queued re-run of the failed run moved workflows_state: %v", summaries(ev))
	}
	run(fakegithub.Check{Name: "CI", Status: "completed", Conclusion: "success", WorkflowID: 1, RunNumber: 6, RunAttempt: 2})
	run(fakegithub.Check{Name: "Deploy", Status: "completed", Conclusion: "success", WorkflowID: 4, RunNumber: 1})
	run(fakegithub.Check{Name: "Deploy", Status: "waiting", WorkflowID: 4, RunNumber: 2})
	if ev := events(def.ID); len(ev) != 2 {
		t.Fatalf("a deploy waiting on approval moved workflows_state: %v", summaries(ev))
	}
	run(fakegithub.Check{Name: "Release", Status: "completed", Conclusion: "failure", WorkflowID: 3, RunNumber: 1, Event: "release", HeadBranch: "v1.0.0"})
	got := events(def.ID)
	wantEvents(t, got,
		"substantive: "+subject+": workflows changed (~workflow:CI), workflows_state success -> failure",
		"substantive: "+subject+": workflows changed (~workflow:CI), workflows_state failure -> success",
		"substantive: "+subject+": workflows changed (+workflow:Release), workflows_state success -> failure",
	)
	if s := repoEvent(t, got[2]).State; s.Workflows["workflow:CI"] != "success" || s.Workflows["workflow:Deploy"] != "success" || s.Workflows["workflow:Flaky"] != "" {
		t.Fatalf("workflows = %v", s.Workflows)
	}
	wantEvents(t, events(loud.ID), "substantive: "+subject+": workflows changed (+workflow:Flaky), workflows_state success -> failure")
}

// A workflow whose runs a busy one pushed off GitHub's newest page keeps its
// state, until the repository no longer has it.
func TestRepoWorkflowOffTheNewestPageKeepsItsState(t *testing.T) {
	t.Parallel()
	gh := fakegithub.New()
	defer gh.Close()
	gh.SetRepo("acme/app", func(r *fakegithub.Repo) {
		r.Runs = []fakegithub.Check{
			{Name: "CI", Status: "completed", Conclusion: "failure", WorkflowID: 1, RunNumber: 1},
			{Name: "Sync", Status: "completed", Conclusion: "success", WorkflowID: 2, RunNumber: 1, Event: "schedule"},
		}
	})
	h := startGitHub(t, gh)
	w := h.watch(api.WatchSpec{Kind: "github.repo", Ref: "acme/app", Target: "a", Interval: "20ms"})
	h.polled(w.ID)

	gh.SetRepo("acme/app", func(r *fakegithub.Repo) {
		for n := range int64(100) {
			r.Runs = append(r.Runs, fakegithub.Check{Name: "Sync", Status: "completed", Conclusion: "success", WorkflowID: 2, RunNumber: n + 2, Event: "schedule"})
		}
	})
	h.polled(w.ID)
	if ev := h.events(w.Subject); len(ev) != 0 {
		t.Fatalf("100 runs of another workflow pushed CI's failure off the page and woke: %v", summaries(ev))
	}
	gh.SetRepo("acme/app", func(r *fakegithub.Repo) { r.DeletedWorkflows = []int64{1} })
	h.polled(w.ID)
	wantEvents(t, h.events(w.Subject), "substantive: github.repo:acme/app: workflows changed (-workflow:CI), workflows_state failure -> success")
}

// Without access to the repository's files, a watch still wakes on all else, and
// a workflow off GitHub's newest page keeps its state.
func TestRepoWithoutAccessToContentsStillWakes(t *testing.T) {
	t.Parallel()
	gh := fakegithub.New()
	defer gh.Close()
	sync := func(n int64) fakegithub.Check {
		return fakegithub.Check{Name: "Sync", Status: "completed", Conclusion: "success", WorkflowID: 2, RunNumber: n}
	}
	gh.SetRepo("acme/app", func(r *fakegithub.Repo) {
		r.ContentsDenied = true
		r.Runs = []fakegithub.Check{{Name: "CI", Status: "completed", Conclusion: "failure", WorkflowID: 1, RunNumber: 1}, sync(1)}
	})
	h := startGitHub(t, gh)
	w := h.watch(api.WatchSpec{Kind: "github.repo", Ref: "acme/app", Target: "a", Interval: "20ms"})
	h.polled(w.ID)
	gh.SetRepo("acme/app", func(r *fakegithub.Repo) {
		for n := range int64(101) {
			r.Runs = append(r.Runs, sync(n+2))
		}
	})
	h.polled(w.ID)
	gh.SetIssue("acme/app#1", func(i *fakegithub.Issue) { i.Title = "hi" })
	h.polled(w.ID)
	events := h.events(w.Subject)
	wantEvents(t, events, "substantive: github.repo:acme/app: issues changed (+#1)")
	if got := repoEvent(t, events[0]).State.Workflows["workflow:CI"]; got != "failure" {
		t.Errorf("CI = %q, want its last state, failure", got)
	}
}

// GitHub lists a workflow as active for good, also after its file is deleted. Its
// last run failed long ago, so a watch from before rouse asked workflows for
// their own runs never read it. It must not wake that watch, nor hide the next
// real failure, also not from under the name of the file that replaced it.
func TestRepoOldFailureOfADeletedWorkflowIsNoNews(t *testing.T) {
	t.Parallel()
	gh := fakegithub.New()
	defer gh.Close()
	ci := func(n int64, conclusion string) fakegithub.Check {
		return fakegithub.Check{Name: "CI", Status: "completed", Conclusion: conclusion, WorkflowID: 1, RunNumber: n}
	}
	gh.SetRepo("acme/app", func(r *fakegithub.Repo) { r.Runs = []fakegithub.Check{ci(1, "success")} })
	h := startGitHub(t, gh)
	w := h.watch(api.WatchSpec{Kind: "github.repo", Ref: "acme/app", Target: "a", Interval: "20ms"})
	h.polled(w.ID)

	gh.SetRepo("acme/app", func(r *fakegithub.Repo) {
		r.Runs = []fakegithub.Check{
			{Name: "Stats", Status: "completed", Conclusion: "failure", WorkflowID: 2, RunNumber: 1},
			{Name: "CI", Status: "completed", Conclusion: "failure", WorkflowID: 3, RunNumber: 1},
		}
		r.DeletedWorkflows = []int64{2, 3}
		for n := range int64(1100) {
			r.Runs = append(r.Runs, ci(n+1, "success"))
		}
	})
	h.polled(w.ID)
	if ev := h.events(w.Subject); len(ev) != 0 {
		t.Fatalf("the old failure of a deleted workflow woke: %v", summaries(ev))
	}
	gh.SetRepo("acme/app", func(r *fakegithub.Repo) { r.Runs = append(r.Runs, ci(1101, "failure")) })
	h.polled(w.ID)
	wantEvents(t, h.events(w.Subject), "substantive: github.repo:acme/app: workflows changed (~workflow:CI), workflows_state success -> failure")
}

// A release run of a workflow, older than every run on a full page of
// default branch runs, is no news about the newer default branch run that
// page pushed off.
func TestRepoOlderReleaseRunNeverReplacesAPushedOffFailure(t *testing.T) {
	t.Parallel()
	gh := fakegithub.New()
	defer gh.Close()
	gh.SetRepo("acme/app", func(r *fakegithub.Repo) {
		r.Runs = []fakegithub.Check{
			{Name: "Build", Status: "completed", Conclusion: "success", WorkflowID: 1, RunNumber: 1, Event: "release", HeadBranch: "v1.0.0"},
			{Name: "Build", Status: "completed", Conclusion: "failure", WorkflowID: 1, RunNumber: 2},
		}
	})
	h := startGitHub(t, gh)
	w := h.watch(api.WatchSpec{Kind: "github.repo", Ref: "acme/app", Target: "a", Interval: "20ms"})
	h.polled(w.ID)

	gh.SetRepo("acme/app", func(r *fakegithub.Repo) {
		for n := range int64(100) {
			r.Runs = append(r.Runs, fakegithub.Check{Name: "Sync", Status: "completed", Conclusion: "success", WorkflowID: 2, RunNumber: n + 1, Event: "schedule"})
		}
	})
	h.polled(w.ID)
	if ev := h.events(w.Subject); len(ev) != 0 {
		t.Fatalf("Build's older release run replaced its failure pushed off the default branch page: %v", summaries(ev))
	}
	// Build kept its failure, so its next run passing is news.
	gh.SetRepo("acme/app", func(r *fakegithub.Repo) {
		r.Runs = append(r.Runs, fakegithub.Check{Name: "Build", Status: "completed", Conclusion: "success", WorkflowID: 1, RunNumber: 3})
	})
	h.polled(w.ID)
	wantEvents(t, h.events(w.Subject), "substantive: github.repo:acme/app: workflows changed (~workflow:Build), workflows_state failure -> success")
}

// Two workflows may share a name. One whose run was skipped never hides the
// other's failure, whichever of the two comes first.
func TestRepoSkippedWorkflowNeverHidesAFailureOfTheSameName(t *testing.T) {
	t.Parallel()
	gh := fakegithub.New()
	defer gh.Close()
	gh.SetRepo("acme/app", func(r *fakegithub.Repo) {
		r.Runs = []fakegithub.Check{
			{Name: "CI", Status: "completed", Conclusion: "success", WorkflowID: 1, RunNumber: 1},
			{Name: "CI", Status: "completed", Conclusion: "success", WorkflowID: 2, RunNumber: 1},
			{Name: "Lint", Status: "completed", Conclusion: "success", WorkflowID: 3, RunNumber: 1},
			{Name: "Lint", Status: "completed", Conclusion: "success", WorkflowID: 4, RunNumber: 1},
		}
	})
	h := startGitHub(t, gh)
	w := h.watch(api.WatchSpec{Kind: "github.repo", Ref: "acme/app", Target: "a", Interval: "20ms"})
	h.polled(w.ID)

	gh.SetRepo("acme/app", func(r *fakegithub.Repo) {
		r.Runs = append(r.Runs,
			fakegithub.Check{Name: "CI", Status: "completed", Conclusion: "failure", WorkflowID: 1, RunNumber: 2},
			fakegithub.Check{Name: "CI", Status: "completed", Conclusion: "skipped", WorkflowID: 2, RunNumber: 2},
			fakegithub.Check{Name: "Lint", Status: "completed", Conclusion: "skipped", WorkflowID: 3, RunNumber: 2},
			fakegithub.Check{Name: "Lint", Status: "completed", Conclusion: "failure", WorkflowID: 4, RunNumber: 2},
		)
	})
	h.polled(w.ID)
	events := h.events(w.Subject)
	wantEvents(t, events, "substantive: github.repo:acme/app: workflows changed (~workflow:CI, ~workflow:Lint), workflows_state success -> failure")
	if s := repoEvent(t, events[0]).State; s.Workflows["workflow:CI"] != "failure" || s.Workflows["workflow:Lint"] != "failure" {
		t.Fatalf("workflows = %v, want CI and Lint failure", s.Workflows)
	}
}

// A review dismissed on the least recently updated of many pull requests shows
// as dismissed, never as the approval it was.
func TestRepoReviewDismissedOnAnOldPullRequestShowsDismissed(t *testing.T) {
	t.Parallel()
	gh := fakegithub.New()
	defer gh.Close()
	gh.SetRepo("acme/app", func(*fakegithub.Repo) {})
	for n := 2; n <= 31; n++ {
		gh.SetPR(fmt.Sprintf("acme/app#%d", n), func(p *fakegithub.PR) {
			p.Title, p.User, p.HeadSHA = fmt.Sprintf("change %d", n), "alice", "s"
		})
	}
	h := startGitHub(t, gh)
	w := h.watch(api.WatchSpec{Kind: "github.repo", Ref: "acme/app", Target: "a", Interval: "20ms"})
	h.polled(w.ID)

	gh.SetPR("acme/app#2", func(p *fakegithub.PR) {
		p.Reviews = []fakegithub.Comment{{ID: 1000, User: "bob", State: "APPROVED"}}
	})
	h.polled(w.ID)
	// Twenty-five other pull requests change in between.
	for n := 3; n <= 27; n++ {
		gh.SetPR(fmt.Sprintf("acme/app#%d", n), func(*fakegithub.PR) {})
	}
	h.polled(w.ID)
	gh.SetPR("acme/app#2", func(p *fakegithub.PR) { p.Reviews[0].State = "DISMISSED" })
	h.polled(w.ID)
	events := h.events(w.Subject)
	wantEvents(t, events,
		"noisy: github.repo:acme/app: reviews changed (noisy wake 1)",
		"noisy: github.repo:acme/app: reviews changed (noisy wake 2)",
	)
	if r := repoEvent(t, events[1]).State.Reviews; len(r) != 1 || r[0].ID.String() != "1000" || r[0].State != "DISMISSED" {
		t.Fatalf("reviews = %+v, want bob's review 1000 DISMISSED", r)
	}
}

// GitHub dates comments to the second. A burst of 100 ignored comments in the
// second of the newest comment the last poll read never hides a comment from
// that second beyond GitHub's newest page.
func TestRepoCommentInTheSecondOfTheLastReadOneWakes(t *testing.T) {
	t.Parallel()
	gh := fakegithub.New()
	defer gh.Close()
	gh.SetRepo("acme/app", func(*fakegithub.Repo) {})
	gh.SetIssue("acme/app#1", func(i *fakegithub.Issue) {
		i.Title, i.Comments = "flaky test", []fakegithub.Comment{{ID: 1, User: "alice", Body: "fails on CI", At: 1000}}
	})
	h := startGitHub(t, gh)
	bot := "ci-bot"
	w := h.watch(api.WatchSpec{Kind: "github.repo", Ref: "acme/app", Target: "a", Interval: "20ms", Policy: api.PolicySpec{Ignore: []transition.Filter{
		{Field: "comments", Match: transition.Match{"author": {Equals: &bot}}},
	}}})
	h.polled(w.ID)

	gh.SetIssue("acme/app#1", func(i *fakegithub.Issue) {
		i.Comments = append(i.Comments, fakegithub.Comment{ID: 2, User: "carol", Body: "fails on main too", At: 1000})
		for id := range int64(100) {
			i.Comments = append(i.Comments, fakegithub.Comment{ID: id + 3, User: bot, Body: "retrying", At: 1000})
		}
	})
	h.polled(w.ID)
	events := h.events(w.Subject)
	wantEvents(t, events, "noisy: github.repo:acme/app: comments changed (#1 by carol) (noisy wake 1)")
	if c := repoEvent(t, events[0]).State.Comments; len(c) != 2 || c[0].Author != "carol" {
		t.Fatalf("comments = %+v, want carol's then alice's", c)
	}
}

// A comment edited into one that ignore drops leaves the watch, and its old
// text never comes back from the stored state.
func TestRepoCommentEditedIntoAnIgnoredOneDropsOut(t *testing.T) {
	t.Parallel()
	gh := fakegithub.New()
	defer gh.Close()
	gh.SetRepo("acme/app", func(*fakegithub.Repo) {})
	gh.SetIssue("acme/app#1", func(i *fakegithub.Issue) {
		i.Title, i.Comments = "flaky test", []fakegithub.Comment{{ID: 1, User: "bob", Body: "fails on main too"}}
	})
	h := startGitHub(t, gh)
	w := h.watch(api.WatchSpec{Kind: "github.repo", Ref: "acme/app", Target: "a", Interval: "20ms", Policy: api.PolicySpec{Ignore: []transition.Filter{
		{Field: "comments", Match: transition.Match{"body": {Regex: "^/"}}},
	}}})
	h.polled(w.ID)

	gh.SetIssue("acme/app#1", func(i *fakegithub.Issue) { i.Comments[0].Body = "/retest" })
	h.polled(w.ID)
	gh.SetIssue("acme/app#1", func(i *fakegithub.Issue) {
		i.Comments = append(i.Comments, fakegithub.Comment{ID: 2, User: "carol", Body: "any update?"})
	})
	h.polled(w.ID)
	events := h.events(w.Subject)
	if len(events) == 0 {
		t.Fatal("carol's comment never woke")
	}
	var comments []string
	for _, c := range repoEvent(t, events[len(events)-1]).State.Comments {
		comments = append(comments, c.Author+": "+c.Body)
	}
	if got := strings.Join(comments, " | "); got != "carol: any update?" {
		t.Fatalf("comments = %s\nwant only carol's: bob's comment, edited into an ignored one, kept its old text", got)
	}
}

// A burst of ignored comments longer than GitHub's newest page never hides
// the comment before it.
func TestRepoCommentBeforeABurstOfIgnoredOnesWakes(t *testing.T) {
	t.Parallel()
	gh := fakegithub.New()
	defer gh.Close()
	gh.SetRepo("acme/app", func(*fakegithub.Repo) {})
	gh.SetIssue("acme/app#1", func(i *fakegithub.Issue) { i.Title = "flaky test" })
	h := startGitHub(t, gh)
	bot := "ci-bot"
	w := h.watch(api.WatchSpec{Kind: "github.repo", Ref: "acme/app", Target: "a", Interval: "20ms", Policy: api.PolicySpec{Ignore: []transition.Filter{
		{Field: "comments", Match: transition.Match{"author": {Equals: &bot}}},
	}}})
	h.polled(w.ID)

	gh.SetIssue("acme/app#1", func(i *fakegithub.Issue) {
		i.Comments = append(i.Comments, fakegithub.Comment{ID: 1, User: "carol", Body: "fails on main too"})
		for id := range int64(100) {
			i.Comments = append(i.Comments, fakegithub.Comment{ID: id + 2, User: bot, Body: "retrying"})
		}
	})
	h.polled(w.ID)
	events := h.events(w.Subject)
	wantEvents(t, events, "noisy: github.repo:acme/app: comments changed (#1 by carol) (noisy wake 1)")
	if c := repoEvent(t, events[0]).State.Comments; len(c) != 1 || c[0].Author != "carol" {
		t.Fatalf("comments = %+v, want carol's", c)
	}
}

// Any comment, even an ignored one, has rouse read a pull request's reviews
// again. The reviews it had are no news, but a new one is.
func TestRepoReportsOnlyNewReviews(t *testing.T) {
	t.Parallel()
	gh := fakegithub.New()
	defer gh.Close()
	gh.SetRepo("acme/app", func(*fakegithub.Repo) {})
	// Thirty open pull requests, #2 the least recently updated, with an old
	// review.
	for n := 2; n <= 31; n++ {
		gh.SetPR(fmt.Sprintf("acme/app#%d", n), func(p *fakegithub.PR) {
			p.Title, p.User, p.HeadSHA = fmt.Sprintf("change %d", n), "alice", "s"
			if n == 2 {
				p.Reviews = []fakegithub.Comment{{ID: 1, User: "bob", State: "CHANGES_REQUESTED", Body: "please split"}}
			}
		})
	}
	h := startGitHub(t, gh)
	me := "me"
	w := h.watch(api.WatchSpec{Kind: "github.repo", Ref: "acme/app", Target: "a", Interval: "20ms", Policy: api.PolicySpec{Ignore: []transition.Filter{
		{Field: "comments", Match: transition.Match{"author": {Equals: &me}}},
	}}})
	h.polled(w.ID)

	gh.SetPR("acme/app#2", func(p *fakegithub.PR) {
		p.Comments = append(p.Comments, fakegithub.Comment{ID: 100, User: me, Body: "rebased"})
	})
	h.polled(w.ID)
	if ev := h.events(w.Subject); len(ev) != 0 {
		t.Fatalf("an ignored comment on #2 made its old review wake: %v", summaries(ev))
	}
	gh.SetPR("acme/app#3", func(p *fakegithub.PR) {
		p.Reviews = append(p.Reviews, fakegithub.Comment{ID: 200, User: "bob", State: "APPROVED"})
	})
	h.polled(w.ID)
	events := h.events(w.Subject)
	wantEvents(t, events, "noisy: github.repo:acme/app: reviews changed (noisy wake 1)")
	if r := repoEvent(t, events[0]).State.Reviews; len(r) != 2 || r[0].ID.String() != "200" {
		t.Fatalf("reviews = %+v, want bob's new review on #3, then the old one on #2", r)
	}
}

// A repository with Actions disabled answers 404 for its runs. The watch
// reads workflows_state none and records no error.
func TestRepoWithActionsDisabled(t *testing.T) {
	t.Parallel()
	gh := fakegithub.New()
	defer gh.Close()
	gh.SetRepo("acme/app", func(r *fakegithub.Repo) { r.ActionsDisabled = true })
	h := startGitHub(t, gh)
	yes := true
	w := h.watch(api.WatchSpec{Kind: "github.repo", Ref: "acme/app", Target: "a", Interval: "20ms", Policy: api.PolicySpec{EmitInitial: &yes}})
	eventually(t, "the first observation", func() bool { return len(h.events(w.Subject)) == 1 })
	h.polled(w.ID)
	if s := repoEvent(t, h.events(w.Subject)[0]).State; s.WorkflowsState != "none" || len(s.Workflows) != 0 {
		t.Fatalf("Actions disabled: workflows %v, workflows_state %q", s.Workflows, s.WorkflowsState)
	}
	if e := h.get(w.ID).LastError; e != "" {
		t.Fatalf("Actions disabled failed the poll: %s", e)
	}
}

// A repository poll that fails part way still reports its change later, and
// once it has, an unchanged repository answers every request with 304.
func TestFailedRepoPollStillReportsTheChangeLater(t *testing.T) {
	t.Parallel()
	gh := fakegithub.New()
	defer gh.Close()
	gh.SetRepo("acme/app", func(*fakegithub.Repo) {})
	h := startGitHub(t, gh)
	w := h.watch(api.WatchSpec{Kind: "github.repo", Ref: "acme/app", Target: "a", Interval: "20ms"})
	h.polled(w.ID)

	gh.Fail("/pulls/comments")
	gh.SetIssue("acme/app#1", func(i *fakegithub.Issue) { i.Title = "crash" })
	eventually(t, "a failed poll", func() bool { return h.get(w.ID).LastError != "" })
	gh.Fail("")
	eventually(t, "the new issue to wake", func() bool { return len(h.events(w.Subject)) == 1 })
	wantEvents(t, h.events(w.Subject), "substantive: github.repo:acme/app: issues changed (+#1)")

	h.polled(w.ID)
	full, notModified := gh.FullResponses(), gh.NotModified()
	h.polled(w.ID)
	h.polled(w.ID)
	if gh.FullResponses() != full || gh.NotModified() == notModified {
		t.Fatalf("unchanged polls got %d full responses and %d 304s, want only 304s", gh.FullResponses()-full, gh.NotModified()-notModified)
	}
}

// A comment on one issue arriving alongside an update to another PR explicitly
// names the commented issue and author so downstream automation cannot confuse
// it with traffic on the PR.
func TestRepoCommentSummaryNamesTargetAndAuthorWithPRUpdateAndBursts(t *testing.T) {
	t.Parallel()
	gh := fakegithub.New()
	defer gh.Close()
	gh.SetRepo("acme/app", func(*fakegithub.Repo) {})
	gh.SetIssue("acme/app#2351", func(i *fakegithub.Issue) { i.Title, i.User = "regression", "lai0602-real" })
	gh.SetPR("acme/app#2352", func(p *fakegithub.PR) { p.Title, p.User, p.HeadSHA = "fix", "dev", "a1" })
	h := startGitHub(t, gh)
	w := h.watch(api.WatchSpec{Kind: "github.repo", Ref: "acme/app", Target: "a", Interval: "1h"})
	subject := "github.repo:acme/app"
	// Each step changes several things, and a poll must see all of them or none.
	poll := func() {
		last := h.get(w.ID).LastPollAt
		h.makeDue(w.ID)
		eventually(t, "the poll", func() bool { return h.get(w.ID).LastPollAt.After(last) })
	}
	poll()

	// (a) Human comment on #2351 alongside PR #2352 push.
	gh.SetIssue("acme/app#2351", func(i *fakegithub.Issue) {
		i.Comments = append(i.Comments, fakegithub.Comment{ID: 10, User: "lai0602-real", UserType: "User", Body: "still happens"})
	})
	gh.SetPR("acme/app#2352", func(p *fakegithub.PR) { p.HeadSHA = "a2" })
	poll()

	// (b) Multiple comments across #2351 and #2352, including repeated bot
	// review comments (already suffixed [bot] + unsuffixed type=Bot like Copilot).
	gh.SetIssue("acme/app#2351", func(i *fakegithub.Issue) {
		i.Comments = append(i.Comments,
			fakegithub.Comment{ID: 20, User: "lai0602-real", UserType: "User", Body: "follow-up 1"},
			fakegithub.Comment{ID: 21, User: "lai0602-real", UserType: "User", Body: "follow-up 2"},
		)
	})
	gh.SetPR("acme/app#2352", func(p *fakegithub.PR) {
		p.ReviewComments = append(p.ReviewComments,
			fakegithub.Comment{ID: 30, User: "coderabbitai[bot]", UserType: "Bot", Body: "nit 1"},
			fakegithub.Comment{ID: 31, User: "coderabbitai[bot]", UserType: "Bot", Body: "nit 2"},
			fakegithub.Comment{ID: 32, User: "Copilot", UserType: "Bot", Body: "checked"},
		)
	})
	poll()

	// (c) Bursty comment storm across 25 issues: the state keeps every comment,
	// and the summary names each target.
	for n := 1; n <= 25; n++ {
		n := n
		gh.SetIssue(fmt.Sprintf("acme/app#%d", n), func(i *fakegithub.Issue) {
			i.Title, i.User = fmt.Sprintf("issue %d", n), "alice"
			i.Comments = append(i.Comments, fakegithub.Comment{
				ID: int64(100 + n), User: fmt.Sprintf("user%02d", n), UserType: "User", Body: "burst",
			})
		})
	}
	poll()

	// (d) Quiet polls after burst stay 100% 304 Not Modified.
	full, notModified := gh.FullResponses(), gh.NotModified()
	poll()
	poll()
	if gh.FullResponses() != full || gh.NotModified() == notModified {
		t.Fatalf("quiet polls got %d full responses and %d 304s, want only 304s", gh.FullResponses()-full, gh.NotModified()-notModified)
	}

	events := h.events(subject)
	if len(events) != 3 {
		t.Fatalf("got %d events (%v), want 3", len(events), summaries(events))
	}
	wantEvents(t, events[:2],
		"substantive: github.repo:acme/app: comments changed (#2351 by lai0602-real), prs changed (~#2352)",
		"noisy: github.repo:acme/app: comments changed (#2351 by lai0602-real, #2352 by Copilot, #2352 by coderabbitai[bot]) (noisy wake 1)",
	)
	first := repoEvent(t, events[0]).State.Comments
	if len(first) != 1 || first[0].Number.String() != "2351" || first[0].Author != "lai0602-real" || first[0].Kind != "comment" {
		t.Fatalf("first event structured comments = %+v", first)
	}
	storm := events[2]
	if !strings.Contains(storm.Summary, "comments changed (#1 by user01, #2 by user02, #3 by user03, #4 by user04, #5 by user05, ") || !strings.Contains(storm.Summary, ", #25 by user25)") {
		t.Fatalf("storm summary = %q, want all 25 targets", storm.Summary)
	}
	if got := len(repoEvent(t, storm).State.Comments); got != 6+25 {
		t.Fatalf("storm stored %d comments, want the 6 before it and all its 25", got)
	}
}

// Upgrading from a persisted v0.4.0 SQLite snapshot emits zero spurious wakes
// when the repository is unchanged, and formats the first new comment cleanly.
func TestRepoLiveUpgradeFromV040Snapshot(t *testing.T) {
	t.Parallel()
	gh := fakegithub.New()
	defer gh.Close()
	gh.SetRepo("acme/app", func(*fakegithub.Repo) {})
	gh.SetIssue("acme/app#2350", func(i *fakegithub.Issue) {
		i.Title, i.User = "existing", "alice"
		i.Comments = []fakegithub.Comment{{ID: 10, User: "alice", UserType: "User", Body: "hi", At: 10}}
	})
	gh.SetIssue("acme/app#2351", func(i *fakegithub.Issue) { i.Title, i.User = "bug", "lai0602-real" })
	gh.SetPR("acme/app#2352", func(p *fakegithub.PR) {
		p.Title, p.User, p.HeadSHA = "fix", "dev", "a1"
		p.ReviewComments = []fakegithub.Comment{
			{ID: 9, User: "coderabbitai[bot]", UserType: "Bot", Body: "summary", At: 9},
			{ID: 8, User: "Copilot", UserType: "Bot", Body: "suggestion", At: 8},
		}
	})

	dir := t.TempDir()
	dbPath := filepath.Join(dir, "rouse.db")
	s, err := store.Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	// Seed an exact v0.4.0 watch + snapshot + cursor directly in SQLite,
	// including an unsuffixed type=Bot account (Copilot).
	v040Fields := map[string]any{
		"issues": map[string]any{
			"#2350": map[string]any{"author": "alice", "labels": []any{}, "title": "existing"},
			"#2351": map[string]any{"author": "lai0602-real", "labels": []any{}, "title": "bug"},
		},
		"prs": map[string]any{
			"#2352": map[string]any{"author": "dev", "draft": false, "head_sha": "a1", "labels": []any{}, "title": "fix"},
		},
		"comments": []any{
			map[string]any{
				"author": "alice", "body": "hi", "created_at": "2023-11-14T22:13:30Z",
				"id": json.Number("10"), "kind": "comment", "number": json.Number("2350"),
			},
			map[string]any{
				"author": "coderabbitai[bot]", "body": "summary", "created_at": "2023-11-14T22:13:29Z",
				"id": json.Number("9"), "kind": "review_comment", "number": json.Number("2352"), "path": "main.go",
			},
			map[string]any{
				"author": "Copilot", "body": "suggestion", "created_at": "2023-11-14T22:13:28Z",
				"id": json.Number("8"), "kind": "review_comment", "number": json.Number("2352"), "path": "main.go",
			},
		},
		"reviews":         []any{},
		"workflows":       map[string]any{},
		"workflows_state": "none",
	}
	fp, err := transition.Fingerprint(v040Fields)
	if err != nil {
		t.Fatal(err)
	}
	v040Cursor := json.RawMessage(`{"polled":true,"comment_mark":"2023-11-14T22:13:30Z","review_comment_mark":"2023-11-14T22:13:29Z","window_reviews":{"2352":[]}}`)
	spec := api.WatchSpec{ID: "repo-v040", Kind: "github.repo", Ref: "acme/app", Target: "a", Interval: "20ms"}
	specRaw, _ := json.Marshal(spec)
	now := time.Now().UTC()
	if _, _, err := s.InsertWatchWithBaseline(context.Background(), store.Watch{
		ID: "repo-v040", Subject: "github.repo:acme/app", ResetKey: "acme/app",
		Spec: specRaw, Origin: store.OriginConfig, Interval: 20 * time.Millisecond, CreatedAt: now,
	}, now, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Apply(context.Background(), now, store.Batch{
		Updates: []store.Update{{
			Stream: store.WatchStream("repo-v040"), Subject: "github.repo:acme/app", WatchID: "repo-v040",
			Cursor: v040Cursor,
			Eval: func(transition.Snapshot) (transition.Snapshot, *transition.Transition, error) {
				return transition.Snapshot{Fields: v040Fields, Fingerprint: fp}, nil, nil
			},
		}},
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	cfg := fmt.Sprintf(`
github_api_url: %s
targets:
  a: {type: exec, command: ["true"]}
watches:
  - {id: repo-v040, kind: github.repo, ref: acme/app, target: a, interval: 20ms}
`, gh.URL)
	h := startIn(t, dir, cfg, quiet())
	subject := "github.repo:acme/app"

	// Multiple cold-then-warm polls with no new activity must emit zero wakes.
	h.polled("repo-v040")
	h.polled("repo-v040")
	if ev := h.events(subject); len(ev) != 0 {
		t.Fatalf("upgraded daemon emitted spurious wake on unchanged v0.4.0 snapshot: %v", summaries(ev))
	}

	// First new comment after upgrade wakes cleanly with target and author.
	gh.SetIssue("acme/app#2351", func(i *fakegithub.Issue) {
		i.Comments = append(i.Comments, fakegithub.Comment{ID: 11, User: "lai0602-real", UserType: "User", Body: "repro", At: 20})
	})
	h.polled("repo-v040")
	wantEvents(t, h.events(subject), "noisy: github.repo:acme/app: comments changed (#2351 by lai0602-real) (noisy wake 1)")
}

// A daemon starting after a crash recovers any outbox rows left delivering
// immediately on startup.
func TestRestartRecoversOrphanedDeliveringRowsImmediately(t *testing.T) {
	t.Parallel()
	bot := newWakeRecorder(t)
	bot.setDown(true)
	cfg := fmt.Sprintf(`
targets:
  bot: {type: webhook, url: %s}
routes:
  - {name: alerts, auth: {type: none}, subject: "{{.rule}}", fields: {status: status}, targets: [bot]}
`, bot.srv.URL)
	dir := t.TempDir()
	h := startIn(t, dir, cfg, quiet())
	if code, out := h.post("/hooks/alerts", http.Header{}, `{"rule":"cpu","status":"firing"}`); code != http.StatusAccepted {
		t.Fatalf("post: %d %v", code, out)
	}
	eventually(t, "pending outbox row", func() bool {
		rows, _, _ := h.client.OutboxPage(context.Background(), "pending", api.Page{})
		return len(rows) == 1 && rows[0].Attempts >= 1
	})
	h.stop()

	// Simulate a prior process crashing mid-delivery.
	s, err := store.Open(filepath.Join(dir, "rouse.db"))
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Retry(context.Background(), 1, time.Now()); err != nil {
		s.Close()
		t.Fatal(err)
	}
	claim, err := s.Claim(context.Background(), "bot", time.Now(), false)
	if err != nil || claim == nil {
		s.Close()
		t.Fatalf("claim for crash simulation: claim=%+v err=%v", claim, err)
	}
	s.Close()

	bot.setDown(false)
	h = startIn(t, dir, cfg, quiet())
	eventually(t, "orphaned delivering row recovered on startup", func() bool { return len(bot.got()) == 1 })
	if got := bot.got()[0]; got.Subject != "cpu" {
		t.Fatalf("recovered wake = %+v", got)
	}
}

// A value-based ignore filter on workflows must apply after unknown runs
// resolve to their stored state, so workflows and workflows_state always agree.
func TestRepoWorkflowsValueIgnoreStaysInSyncWithState(t *testing.T) {
	t.Parallel()
	gh := fakegithub.New()
	defer gh.Close()
	gh.SetRepo("acme/app", func(r *fakegithub.Repo) {
		r.Runs = []fakegithub.Check{{Name: "CI", Status: "completed", Conclusion: "failure", WorkflowID: 1, RunNumber: 1}}
	})
	dir := t.TempDir()
	h := startIn(t, dir, fmt.Sprintf(`
github_api_url: %s
targets:
  a: {type: exec, command: ["true"]}
watches:
  - {id: repo, kind: github.repo, ref: "acme/app", target: a, interval: 20ms}
`, gh.URL), quiet())
	h.polled("repo")
	h.stop()

	// Now CI is in flight ("unknown") and config adds a value-based ignore
	// filter on "failure". Resolving "unknown" -> stored "failure" must be
	// filtered before computing workflows_state so both agree on empty / "none".
	gh.SetRepo("acme/app", func(r *fakegithub.Repo) {
		r.Runs = append(r.Runs, fakegithub.Check{Name: "CI", Status: "in_progress", WorkflowID: 1, RunNumber: 2})
	})
	h = startIn(t, dir, fmt.Sprintf(`
github_api_url: %s
targets:
  a: {type: exec, command: ["true"]}
watches:
  - id: repo
    kind: github.repo
    ref: "acme/app"
    target: a
    interval: 20ms
    policy:
      ignore:
        - {field: workflows, match: {value: {equals: "failure"}}}
`, gh.URL), quiet())
	h.polled("repo")

	events := h.events("github.repo:acme/app")
	wantEvents(t, events, "substantive: github.repo:acme/app: workflows changed (-workflow:CI), workflows_state failure -> none")
	if s := repoEvent(t, events[0]).State; len(s.Workflows) != 0 || s.WorkflowsState != "none" {
		t.Fatalf("workflows = %v, workflows_state = %q; want empty and none", s.Workflows, s.WorkflowsState)
	}
}

func TestControlPlaneValidationAndBounds(t *testing.T) {
	t.Setenv("ROUSE_TOKEN", "tok")
	h := start(t, "targets:\n  a: {type: exec, command: [\"true\"]}\n")

	// Typo in outbox status query param returns 400 listing valid values.
	_, _, err := h.client.OutboxPage(context.Background(), "pendng", api.Page{})
	var apiErr *api.APIError
	if !errors.As(err, &apiErr) || apiErr.Code != http.StatusBadRequest {
		t.Fatalf("bad outbox status: err = %v, want 400", err)
	}
	for _, valid := range []string{"pending", "delivering", "delivered", "dead"} {
		if !strings.Contains(apiErr.Message, valid) {
			t.Errorf("bad outbox status message %q does not list %q", apiErr.Message, valid)
		}
	}

	// API http.json watch with reserved field "prev" returns 400.
	_, err = h.client.AddWatch(context.Background(),
		api.WatchSpec{Kind: "http.json", Ref: "http://127.0.0.1:1/x", Target: "a", Fields: map[string]string{"prev": "x"}}, api.AddWatchOptions{})
	if !errors.As(err, &apiErr) || apiErr.Code != http.StatusBadRequest || !strings.Contains(apiErr.Message, "prev") {
		t.Fatalf("reserved field prev via API: err = %v, want 400 naming prev", err)
	}

	// API watch with invalid regex in policy fails fast at add time.
	_, err = h.client.AddWatch(context.Background(), api.WatchSpec{
		Kind: "http.json", Ref: "http://127.0.0.1:1/x", Target: "a", Fields: map[string]string{"s": "s"},
		Policy: api.PolicySpec{EmitWhen: transition.Match{"s": {Regex: "[unclosed"}}},
	}, api.AddWatchOptions{})
	if !errors.As(err, &apiErr) || apiErr.Code != http.StatusBadRequest {
		t.Fatalf("invalid regex via API: err = %v, want 400", err)
	}

	for _, query := range []string{"limit=-1", "limit=x", "before_id=0", "before_id=x", "after_id=-1", "after_id="} {
		if _, err := pageParam(httptest.NewRequest("GET", "/api/v1/events?"+query, nil), 20); err == nil {
			t.Errorf("pageParam accepted %q", query)
		}
	}
	page, err := pageParam(httptest.NewRequest("GET", "/api/v1/events?limit=999999&before_id=7&after_id=0", nil), 20)
	if err != nil || page.Limit != 999999 || page.Before != 7 || page.After == nil || *page.After != 0 {
		t.Errorf("pageParam = %+v, %v", page, err)
	}
	if page, err := pageParam(httptest.NewRequest("GET", "/api/v1/events?limit=0", nil), 20); err != nil || page.Limit != 0 {
		t.Errorf("limit=0: %+v, %v; want no limit", page, err)
	}
	if page, err := pageParam(httptest.NewRequest("GET", "/api/v1/events", nil), 20); err != nil || page.Limit != 20 {
		t.Errorf("no limit: %+v, %v; want the default", page, err)
	}
}

// Active API watches persisted in SQLite keep their compiled policy semantics
// across daemon restarts.
func TestRestartKeepsPersistedAPIWatchPolicy(t *testing.T) {
	t.Parallel()
	var state atomic.Value
	state.Store("a")
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintf(w, `{"s":%q}`, state.Load().(string))
	}))
	defer srv.Close()

	cfg := "targets:\n  a: {type: exec, command: [\"true\"]}\n"
	dir := t.TempDir()
	h := startIn(t, dir, cfg, quiet())
	w := h.watch(api.WatchSpec{
		Kind: "http.json", Ref: srv.URL, Fields: map[string]string{"s": "s"}, Target: "a", Interval: "20ms",
		Policy: api.PolicySpec{EmitWhen: transition.Match{"s": {Regex: "^b$"}}},
	})
	h.polled(w.ID)
	h.stop()

	h = startIn(t, dir, cfg, quiet())
	h.polled(w.ID)
	state.Store("b")
	eventually(t, "restarted API watch to emit", func() bool { return len(h.events(w.Subject)) == 1 })
	wantEvents(t, h.events(w.Subject), "substantive: "+w.Subject+": s a -> b")
}

// Restarting rouse serve on a quiet github.repo watch must produce zero false
// review wakes, also for PRs updated since without a review. A genuinely new
// review after restart still wakes.
func TestRepoWatchRestartQuietProducesZeroFalseReviewWakes(t *testing.T) {
	t.Parallel()
	gh := fakegithub.New()
	defer gh.Close()
	gh.SetRepo("acme/app", func(*fakegithub.Repo) {})
	for n := 2; n <= 31; n++ {
		gh.SetPR(fmt.Sprintf("acme/app#%d", n), func(p *fakegithub.PR) {
			p.Title, p.User, p.HeadSHA = fmt.Sprintf("change %d", n), "alice", "s"
			switch n {
			case 2:
				p.Reviews = []fakegithub.Comment{{ID: 1, User: "bob", State: "CHANGES_REQUESTED", Body: "please split"}}
			case 3:
				p.Reviews = []fakegithub.Comment{{ID: 2, User: "dave", State: "APPROVED", Body: "ship"}}
			case 10:
				p.Reviews = []fakegithub.Comment{{ID: 3, User: "alice", State: "APPROVED", Body: "lgtm"}}
			}
		})
	}
	cfg := fmt.Sprintf(`
github_api_url: %s
targets:
  a: {type: exec, command: ["true"]}
watches:
  - id: repo
    kind: github.repo
    ref: "acme/app"
    target: a
    interval: 20ms
    policy:
      ignore:
        - {field: comments, match: {author: {equals: "me"}}}
`, gh.URL)

	dir := t.TempDir()
	h := startIn(t, dir, cfg, quiet())
	subject := "github.repo:acme/app"
	h.polled("repo")

	// An ignored comment updates #2 before the restart.
	gh.SetPR("acme/app#2", func(p *fakegithub.PR) {
		p.Comments = append(p.Comments, fakegithub.Comment{ID: 100, User: "me", Body: "rebased"})
	})
	h.polled("repo")
	if ev := h.events(subject); len(ev) != 0 {
		t.Fatalf("before restart: unexpected wakes: %v", summaries(ev))
	}
	h.stop()

	// Restart on the same database directory with a cold in-memory HTTP cache.
	h = startIn(t, dir, cfg, quiet())
	h.polled("repo")
	h.polled("repo")
	if ev := h.events(subject); len(ev) != 0 {
		t.Fatalf("quiet restart emitted false review wakes: %v", summaries(ev))
	}

	// One updates #3 after it; the persisted cursor still knows its old review.
	gh.SetPR("acme/app#3", func(p *fakegithub.PR) {
		p.Comments = append(p.Comments, fakegithub.Comment{ID: 101, User: "me", Body: "ping"})
	})
	h.polled("repo")
	if ev := h.events(subject); len(ev) != 0 {
		t.Fatalf("a PR updated after restart woke on its old review: %v", summaries(ev))
	}

	// A genuinely new review after restart still wakes with only the new review
	// added alongside the baseline reviews.
	gh.SetPR("acme/app#2", func(p *fakegithub.PR) {
		p.Reviews = append(p.Reviews, fakegithub.Comment{ID: 500, User: "carol", State: "APPROVED", Body: "looks great"})
	})
	h.polled("repo")
	events := h.events(subject)
	wantEvents(t, events, "noisy: github.repo:acme/app: reviews changed (noisy wake 1)")
	var ids []string
	for _, r := range repoEvent(t, events[0]).State.Reviews {
		ids = append(ids, r.Author+":"+r.ID.String())
	}
	if got := strings.Join(ids, " "); got != "carol:500 alice:3 dave:2 bob:1" {
		t.Fatalf("reviews = %q, want %q", got, "carol:500 alice:3 dave:2 bob:1")
	}
}

// A >100-comment burst that arrives while rouse serve is down must not drop
// comments pushed past page 1 when the daemon restarts.
func TestRepoWatchRestartDoesNotDropCommentBurstsDuringDowntime(t *testing.T) {
	t.Parallel()
	gh := fakegithub.New()
	defer gh.Close()
	gh.SetRepo("acme/app", func(*fakegithub.Repo) {})
	gh.SetIssue("acme/app#1", func(i *fakegithub.Issue) {
		i.Title = "flaky test"
		i.Comments = []fakegithub.Comment{{ID: 1, User: "alice", Body: "initial report"}}
	})
	cfg := fmt.Sprintf(`
github_api_url: %s
targets:
  a: {type: exec, command: ["true"]}
watches:
  - id: repo
    kind: github.repo
    ref: "acme/app"
    target: a
    interval: 20ms
    policy:
      ignore:
        - {field: comments, match: {author: {equals: "ci-bot"}}}
`, gh.URL)

	dir := t.TempDir()
	h := startIn(t, dir, cfg, quiet())
	subject := "github.repo:acme/app"
	h.polled("repo")
	h.stop()

	// Downtime burst: carol posts a real comment, followed by 120 ignored bot
	// comments that push carol's comment onto page 2.
	gh.SetIssue("acme/app#1", func(i *fakegithub.Issue) {
		i.Comments = append(i.Comments, fakegithub.Comment{ID: 1000, User: "carol", Body: "critical regression"})
		for id := range int64(120) {
			i.Comments = append(i.Comments, fakegithub.Comment{ID: 1001 + id, User: "ci-bot", Body: "retrying"})
		}
	})

	h = startIn(t, dir, cfg, quiet())
	h.polled("repo")
	events := h.events(subject)
	wantEvents(t, events, "noisy: github.repo:acme/app: comments changed (#1 by carol) (noisy wake 1)")
	var ids []string
	for _, c := range repoEvent(t, events[0]).State.Comments {
		ids = append(ids, c.Author+":"+c.ID.String())
	}
	if got := strings.Join(ids, " "); got != "carol:1000 alice:1" {
		t.Fatalf("comments = %q, want %q", got, "carol:1000 alice:1")
	}
}

func TestRegistrationVerificationFailsFastAndRedactsSecrets(t *testing.T) {
	gh := fakegithub.New()
	defer gh.Close()
	t.Setenv("GITHUB_TOKEN", "test-token")
	t.Setenv("ROUSE_TOKEN", "tok")

	var status atomic.Int32
	asked := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/slow" {
			close(asked)
			<-r.Context().Done()
			return
		}
		w.WriteHeader(int(status.Load()))
		fmt.Fprintf(w, "denied auth=%s url=http://%s%s query=%s", r.Header.Get("Authorization"), r.Host, r.URL, r.URL.RawQuery)
	}))
	defer srv.Close()

	var logs syncBuffer
	opts := quiet()
	opts.Log = slog.New(slog.NewTextHandler(&logs, nil))
	h := startIn(t, t.TempDir(), fmt.Sprintf("github_api_url: %s\ntargets:\n  a: {type: exec, command: [\"true\"]}\n", gh.URL), opts)

	// Missing GitHub PR fails fast with 422 and is not persisted.
	_, err := h.client.AddWatch(context.Background(),
		api.WatchSpec{Kind: "github.pr", Ref: "acme/app#404", Target: "a"}, api.AddWatchOptions{})
	var apiErr *api.APIError
	if !errors.As(err, &apiErr) || apiErr.Code != http.StatusUnprocessableEntity || !strings.Contains(apiErr.Message, "404") {
		t.Fatalf("missing PR: err = %v, want 422 mentioning 404", err)
	}

	// 401 http.json fails fast with 422 and redacts URL query and header secrets.
	status.Store(http.StatusUnauthorized)
	_, err = h.client.AddWatch(context.Background(), api.WatchSpec{
		Kind: "http.json", Ref: srv.URL + "/x?token=q-secret-123",
		Fields: map[string]string{"s": "s"}, Target: "a",
		Headers: map[string]string{"Authorization": "Bearer hdr-secret-456"},
	}, api.AddWatchOptions{})
	if !errors.As(err, &apiErr) || apiErr.Code != http.StatusUnprocessableEntity || !strings.Contains(apiErr.Message, "401") {
		t.Fatalf("401 http.json: err = %v, want 422 mentioning 401", err)
	}
	for _, secret := range []string{"q-secret-123", "hdr-secret-456"} {
		if strings.Contains(apiErr.Message, secret) {
			t.Errorf("registration error %q leaked %q", apiErr.Message, secret)
		}
		if strings.Contains(logs.String(), secret) {
			t.Errorf("the log leaked %q:\n%s", secret, logs.String())
		}
	}
	if log := logs.String(); !strings.Contains(log, "subject=http.json:"+srv.URL+"/x?redacted err=") || !strings.Contains(log, " 401 denied auth=[redacted]") {
		t.Errorf("the log does not say why the watch was refused:\n%s", log)
	}

	// A credential typed into the name of a header is refused without quoting it.
	before := len(logs.String())
	_, err = h.client.AddWatch(context.Background(), api.WatchSpec{
		Kind: "http.json", Ref: srv.URL + "/x", Fields: map[string]string{"s": "s"}, Target: "a",
		Headers: map[string]string{"Authorization Bearer name-secret-789": "x"},
	}, api.AddWatchOptions{})
	if !errors.As(err, &apiErr) || apiErr.Code != http.StatusBadRequest {
		t.Errorf("invalid header name: err = %v, want 400", err)
	}
	if said := fmt.Sprint(err, logs.String()[before:]); strings.Contains(said, "name-secret-789") {
		t.Errorf("the name of a header leaked: %s", said)
	}

	// A client that leaves early gets no answer, so only the log has the reason.
	ctx, leave := context.WithCancel(context.Background())
	go func() {
		<-asked
		leave()
	}()
	if _, err = h.client.AddWatch(ctx, api.WatchSpec{
		Kind: "http.json", Ref: srv.URL + "/slow", Fields: map[string]string{"s": "s"}, Target: "a",
	}, api.AddWatchOptions{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("client that left: err = %v, want context canceled", err)
	}
	eventually(t, "the log of a watch whose client left", func() bool {
		return strings.Contains(logs.String(), "GET "+srv.URL+"/slow: context canceled")
	})

	// 500 http.json fails fast with 502.
	status.Store(http.StatusInternalServerError)
	_, err = h.client.AddWatch(context.Background(), api.WatchSpec{
		Kind: "http.json", Ref: srv.URL + "/x", Fields: map[string]string{"s": "s"}, Target: "a",
	}, api.AddWatchOptions{})
	if !errors.As(err, &apiErr) || apiErr.Code != http.StatusBadGateway || !strings.Contains(apiErr.Message, "500") {
		t.Fatalf("500 http.json: err = %v, want 502 mentioning 500", err)
	}

	// Invalid no_verify query param returns 400.
	body, _ := json.Marshal(api.WatchSpec{Kind: "http.json", Ref: srv.URL + "/x", Fields: map[string]string{"s": "s"}, Target: "a"})
	req, _ := http.NewRequest("POST", h.base+"/api/v1/watches?no_verify=maybe", bytes.NewReader(body))
	req.Header.Set("Authorization", "Bearer tok")
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("bad no_verify: status = %d, want 400", resp.StatusCode)
	}

	// None of the failed registrations persisted a watch.
	watches, err := h.client.WatchesFiltered(context.Background(), api.WatchListOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if len(watches) != 0 {
		t.Fatalf("failed registrations persisted %d watch(es): %+v", len(watches), watches)
	}
}

// A verified github.repo watch commits its initial durable RepoCursor
// atomically alongside its baseline snapshot at registration time.
func TestRegistrationVerificationCommitsInitialRepoCursorAtomically(t *testing.T) {
	t.Parallel()
	gh := fakegithub.New()
	defer gh.Close()
	gh.SetRepo("acme/app", func(*fakegithub.Repo) {})
	gh.SetIssue("acme/app#1", func(i *fakegithub.Issue) {
		i.Title = "crash"
		i.Comments = []fakegithub.Comment{{ID: 1, User: "alice", Body: "hi"}}
	})
	h := startGitHub(t, gh)

	w := h.watch(api.WatchSpec{Kind: "github.repo", Ref: "acme/app", Target: "a", Interval: "1h"})
	cur, err := h.d.store.Cursor(context.Background(), store.WatchStream(w.ID))
	if err != nil {
		t.Fatal(err)
	}
	if string(cur) == "{}" || !strings.Contains(string(cur), `"polled":true`) {
		t.Fatalf("verified github.repo initial cursor = %s, want persisted RepoCursor with polled=true", cur)
	}
}

func TestRegistrationVerificationBaselinesWithoutDoublePollAndEmitInitial(t *testing.T) {
	t.Parallel()
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.Write([]byte(`{"status":"ok"}`))
	}))
	defer srv.Close()
	agent := newWakeRecorder(t)
	h := start(t, fmt.Sprintf("targets:\n  agent: {type: webhook, url: %s}\n", agent.srv.URL))

	// Default watch: verifies once, stores baseline, schedules next poll an interval out (no t=0 double-poll).
	w1 := h.watch(api.WatchSpec{
		Kind: "http.json", Ref: srv.URL + "/a", Fields: map[string]string{"status": "status"},
		Target: "agent", Interval: "1h",
	})
	if w1.LastPollAt.IsZero() || w1.NextPollAt.Sub(w1.LastPollAt) < 30*time.Minute {
		t.Fatalf("verified watch schedule: last=%v next=%v", w1.LastPollAt, w1.NextPollAt)
	}
	time.Sleep(80 * time.Millisecond)
	if got := hits.Load(); got != 1 {
		t.Fatalf("verified watch polled %d times at registration, want 1", got)
	}
	if evs := h.events(w1.Subject); len(evs) != 0 {
		t.Fatalf("silent baseline emitted %v", summaries(evs))
	}

	// Watch with emit_initial=true: verifies once, commits baseline and emits the initial wake immediately.
	yes := true
	w2 := h.watch(api.WatchSpec{
		Kind: "http.json", Ref: srv.URL + "/b", Fields: map[string]string{"status": "status"},
		Target: "agent", Interval: "1h", Policy: api.PolicySpec{EmitInitial: &yes},
	})
	eventually(t, "initial wake delivered", func() bool { return len(agent.got()) == 1 })
	if wake := agent.got()[0]; wake.Kind != transition.Initial || wake.WatchID != w2.ID || wake.State["status"] != "ok" {
		t.Fatalf("initial wake = %+v", wake)
	}
	time.Sleep(80 * time.Millisecond)
	if got := hits.Load(); got != 2 {
		t.Fatalf("total hits after two verified watches = %d, want 2", got)
	}
}

func TestNoVerifyRegistersUnreachableWatchImmediately(t *testing.T) {
	t.Parallel()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNotFound)
	}))
	srv.Close() // closed immediately -> unreachable
	h := start(t, "targets:\n  a: {type: exec, command: [\"true\"]}\n")

	w := h.watchNoVerify(api.WatchSpec{
		Kind: "http.json", Ref: srv.URL, Fields: map[string]string{"s": "s"}, Target: "a", Interval: "1h",
	})
	stored := h.get(w.ID)
	if stored.ID != w.ID || stored.Status != "active" {
		t.Fatalf("no_verify watch = %+v", stored)
	}
}

func TestPermanentFailureEmitsSingleErrorWakeBacksOffAndResetsOnRecovery(t *testing.T) {
	t.Parallel()
	var code atomic.Int32
	code.Store(http.StatusOK)
	var polls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		polls.Add(1)
		c := int(code.Load())
		if c != http.StatusOK {
			w.WriteHeader(c)
			fmt.Fprintf(w, "upstream %d auth=%s url=http://%s%s", c, r.Header.Get("Authorization"), r.Host, r.URL)
			return
		}
		w.Write([]byte(`{"s":"ok"}`))
	}))
	defer srv.Close()

	agent := newWakeRecorder(t)
	h := start(t, fmt.Sprintf("poll_backoff_max: 200ms\ntargets:\n  agent: {type: webhook, url: %s}\n", agent.srv.URL))

	w := h.watch(api.WatchSpec{
		Kind: "http.json", Ref: srv.URL + "/status?key=url-s3cret", Fields: map[string]string{"s": "s"},
		Headers: map[string]string{"Authorization": "Bearer hdr-s3cret"},
		Target:  "agent", Interval: "20ms", Args: map[string]string{"session": "s-err"},
	})

	// Trigger permanent 404 failure.
	code.Store(http.StatusNotFound)
	eventually(t, "single error wake on 404", func() bool { return len(agent.got()) == 1 })
	wake := agent.got()[0]
	if wake.Kind != transition.Error || wake.WatchID != w.ID || wake.Subject != w.Subject || wake.Args["session"] != "s-err" {
		t.Fatalf("error wake = %+v", wake)
	}
	if !strings.Contains(wake.Summary, "poll error:") || !strings.Contains(wake.Error, "404") {
		t.Fatalf("error wake summary=%q error=%q", wake.Summary, wake.Error)
	}
	for _, secret := range []string{"url-s3cret", "hdr-s3cret"} {
		if strings.Contains(wake.Summary, secret) || strings.Contains(wake.Error, secret) {
			t.Errorf("error wake leaked secret %q: summary=%q error=%q", secret, wake.Summary, wake.Error)
		}
	}

	// Wait for at least 3 consecutive failures: backoff must grow and NO second error wake may fire.
	eventually(t, "multiple failed polls", func() bool {
		stored, err := h.d.store.Watch(context.Background(), w.ID)
		return err == nil && stored.ConsecutiveFailures >= 3
	})
	stored, err := h.d.store.Watch(context.Background(), w.ID)
	if err != nil {
		t.Fatal(err)
	}
	if gap := stored.NextPollAt.Sub(stored.LastPollAt); gap < 80*time.Millisecond {
		t.Fatalf("expected exponential backoff >= 80ms after %d failures, got %s", stored.ConsecutiveFailures, gap)
	}
	if !stored.ErrorWoken {
		t.Fatal("ErrorWoken should be true during outage")
	}
	if len(agent.got()) != 1 {
		t.Fatalf("got %d wakes during single outage, want exactly 1", len(agent.got()))
	}

	// Recover upstream: failure state resets and normal polling resumes.
	code.Store(http.StatusOK)
	eventually(t, "watch recovery", func() bool {
		st, err := h.d.store.Watch(context.Background(), w.ID)
		return err == nil && st.ConsecutiveFailures == 0 && !st.ErrorWoken && st.LastError == ""
	})

	// A second distinct permanent outage (410 Gone) emits one new error wake.
	code.Store(http.StatusGone)
	eventually(t, "second outage error wake on 410", func() bool { return len(agent.got()) == 2 })
	if second := agent.got()[1]; second.Kind != transition.Error || !strings.Contains(second.Error, "410") {
		t.Fatalf("second error wake = %+v", second)
	}
}

func TestPermanentAuthAndForbiddenCodesTriggerErrorWake(t *testing.T) {
	t.Parallel()
	for _, statusCode := range []int{http.StatusUnauthorized, http.StatusForbidden} {
		t.Run(fmt.Sprintf("status_%d", statusCode), func(t *testing.T) {
			var code atomic.Int32
			code.Store(http.StatusOK)
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if c := int(code.Load()); c != http.StatusOK {
					w.WriteHeader(c)
					fmt.Fprintf(w, "access denied %d", c)
					return
				}
				w.Write([]byte(`{"s":"ok"}`))
			}))
			defer srv.Close()

			agent := newWakeRecorder(t)
			h := start(t, fmt.Sprintf("targets:\n  agent: {type: webhook, url: %s}\n", agent.srv.URL))
			w := h.watch(api.WatchSpec{Kind: "http.json", Ref: srv.URL, Fields: map[string]string{"s": "s"}, Target: "agent", Interval: "20ms"})

			code.Store(int32(statusCode))
			eventually(t, "permanent error wake", func() bool { return len(agent.got()) == 1 })
			stored, _ := h.d.store.Watch(context.Background(), w.ID)
			if stored.ConsecutiveFailures < 1 || !stored.ErrorWoken {
				t.Fatalf("stored = %+v, want consecutive_failures>=1 and error_woken=true", stored)
			}
			if got := agent.got()[0]; got.Kind != transition.Error || !strings.Contains(got.Error, fmt.Sprintf("%d", statusCode)) {
				t.Fatalf("wake = %+v", got)
			}
		})
	}
}

func TestGitHub401RefreshesTokenBeforeErrorWake(t *testing.T) {
	var rejectAll atomic.Bool
	var acceptedTok atomic.Value
	acceptedTok.Store("tok-old")
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if rejectAll.Load() || r.Header.Get("Authorization") != "Bearer "+acceptedTok.Load().(string) {
			w.WriteHeader(http.StatusUnauthorized)
			w.Write([]byte(`{"message":"Bad credentials"}`))
			return
		}
		if strings.HasSuffix(r.URL.Path, "/issues/1") {
			w.Write([]byte(`{"state":"open","labels":[],"assignees":[]}`))
			return
		}
		w.Write([]byte(`[]`))
	}))
	defer srv.Close()

	t.Setenv("GITHUB_TOKEN", "tok-old")
	agent := newWakeRecorder(t)
	h := start(t, fmt.Sprintf("github_api_url: %s\ntargets:\n  agent: {type: webhook, url: %s}\n", srv.URL, agent.srv.URL))

	w := h.watch(api.WatchSpec{Kind: "github.issue", Ref: "acme/app#1", Target: "agent", Interval: "20ms"})

	// Rotate token on both server and env: next poll gets 401 on cached tok-old,
	// refreshes to tok-new, and succeeds without emitting an error wake.
	acceptedTok.Store("tok-new")
	t.Setenv("GITHUB_TOKEN", "tok-new")
	h.polled(w.ID)
	h.polled(w.ID)
	if len(agent.got()) != 0 {
		t.Fatalf("token rotation emitted spurious wakes: %+v", agent.got())
	}

	// Now reject all tokens -> permanent 401 emits exactly one error wake.
	rejectAll.Store(true)
	eventually(t, "permanent 401 error wake", func() bool { return len(agent.got()) == 1 })
	if wake := agent.got()[0]; wake.Kind != transition.Error || !strings.Contains(wake.Error, "401") {
		t.Fatalf("wake = %+v", wake)
	}
}

func TestTransientFailuresEmitSingleErrorWakeAtThresholdAndReset(t *testing.T) {
	t.Parallel()
	var failing atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if failing.Load() {
			w.WriteHeader(http.StatusInternalServerError)
			w.Write([]byte("internal error"))
			return
		}
		w.Write([]byte(`{"s":"ok"}`))
	}))
	defer srv.Close()

	agent := newWakeRecorder(t)
	h := start(t, fmt.Sprintf("poll_backoff_max: 2h\ntargets:\n  agent: {type: webhook, url: %s}\n", agent.srv.URL))

	w := h.watch(api.WatchSpec{Kind: "http.json", Ref: srv.URL, Fields: map[string]string{"s": "s"}, Target: "agent", Interval: "1h"})
	// poll lets the next poll come due and waits until failures says it is recorded.
	poll := func(failures int) store.Watch {
		t.Helper()
		h.pass(3 * time.Hour)
		var st store.Watch
		eventually(t, fmt.Sprintf("a poll that leaves %d failures", failures), func() bool {
			var err error
			st, err = h.d.store.Watch(context.Background(), w.ID)
			return err == nil && st.ConsecutiveFailures == failures
		})
		return st
	}

	// First N-1 (4) transient 500s must NOT emit an error wake and must stay at
	// normal interval cadence (no exponential doubling yet).
	failing.Store(true)
	var st store.Watch
	for n := range defaultOutageFailures - 1 {
		st = poll(n + 1)
	}
	if st.ErrorWoken || len(agent.got()) != 0 {
		t.Fatalf("emitted error wake before threshold: error_woken=%v wakes=%+v", st.ErrorWoken, agent.got())
	}
	if gap := st.NextPollAt.Sub(st.LastPollAt); gap >= 90*time.Minute {
		t.Fatalf("transient failure %d backed off before error wake: gap=%s (want the normal 1h interval)", st.ConsecutiveFailures, gap)
	}

	// Failure N (5) emits exactly one error wake and starts exponential backoff;
	// subsequent failures do not emit a second wake.
	poll(defaultOutageFailures)
	eventually(t, "error wake at threshold", func() bool { return len(agent.got()) == 1 })
	poll(defaultOutageFailures + 1)
	if st = poll(defaultOutageFailures + 2); st.NextPollAt.Sub(st.LastPollAt) < 2*time.Hour {
		t.Fatalf("expected backoff >= 2h after error wake, got %s", st.NextPollAt.Sub(st.LastPollAt))
	}
	if len(agent.got()) != 1 {
		t.Fatalf("got %d wakes during transient outage, want 1", len(agent.got()))
	}
	if wake := agent.got()[0]; wake.Kind != transition.Error || !strings.Contains(wake.Error, "500") {
		t.Fatalf("transient error wake = %+v", wake)
	}

	// Recovery resets consecutive_failures and error_woken so a later outage wakes once again.
	failing.Store(false)
	if st = poll(0); st.ErrorWoken {
		t.Fatal("recovery from the transient outage kept error_woken")
	}
	failing.Store(true)
	for n := range defaultOutageFailures {
		poll(n + 1)
	}
	eventually(t, "second transient outage wake", func() bool { return len(agent.got()) == 2 })
}

func TestRateLimitDoesNotTriggerErrorWake(t *testing.T) {
	t.Parallel()
	for name, respond := range map[string]func(http.ResponseWriter){
		"429 Too Many Requests": func(w http.ResponseWriter) {
			w.Header().Set("Retry-After", "1")
			w.WriteHeader(http.StatusTooManyRequests)
			w.Write([]byte("slow down"))
		},
		"403 GitHub rate limit": func(w http.ResponseWriter) {
			w.Header().Set("X-RateLimit-Remaining", "0")
			w.Header().Set("X-RateLimit-Reset", fmt.Sprintf("%d", time.Now().Add(time.Second).Unix()))
			w.WriteHeader(http.StatusForbidden)
			w.Write([]byte(`{"message":"API rate limit exceeded"}`))
		},
	} {
		t.Run(name, func(t *testing.T) {
			var limited atomic.Bool
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if limited.Load() {
					respond(w)
					return
				}
				w.Write([]byte(`{"s":"ok"}`))
			}))
			defer srv.Close()

			agent := newWakeRecorder(t)
			h := start(t, fmt.Sprintf("targets:\n  agent: {type: webhook, url: %s}\n", agent.srv.URL))
			w := h.watch(api.WatchSpec{Kind: "http.json", Ref: srv.URL, Fields: map[string]string{"s": "s"}, Target: "agent", Interval: "20ms"})

			limited.Store(true)
			eventually(t, "rate limit recorded", func() bool { return strings.Contains(h.get(w.ID).LastError, "rate limited") })
			time.Sleep(80 * time.Millisecond)

			stored, err := h.d.store.Watch(context.Background(), w.ID)
			if err != nil {
				t.Fatal(err)
			}
			if stored.ConsecutiveFailures != 0 || stored.ErrorWoken {
				t.Fatalf("rate limit corrupted failure state: %+v", stored)
			}
			if len(agent.got()) != 0 {
				t.Fatalf("rate limit emitted spurious wake(s): %+v", agent.got())
			}
		})
	}
}

// An exec target reading {{.State.s}} must deliver kind:"error" wakes cleanly
// (both with last-known snapshot state and on a --no-verify watch with no
// snapshot yet) without wedging or head-of-line blocking later transitions.
func TestErrorWakePreservesStateAndNeverHeadOfLineBlocksExecTarget(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	logPath := filepath.Join(dir, "deliveries.log")
	hookPath := filepath.Join(dir, "hook.sh")
	script := fmt.Sprintf("#!/bin/sh\nprintf '%%s|%%s|%%s\\n' \"$1\" \"$2\" \"$3\" >> %q\n", logPath)
	if err := os.WriteFile(hookPath, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	readLines := func() []string {
		data, err := os.ReadFile(logPath)
		if err != nil || len(data) == 0 {
			return nil
		}
		return strings.Split(strings.TrimSuffix(string(data), "\n"), "\n")
	}

	var mu sync.Mutex
	mode := "ok"
	val := "a"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		m, v := mode, val
		mu.Unlock()
		if r.URL.Path == "/missing" || m == "404" {
			w.WriteHeader(http.StatusNotFound)
			w.Write([]byte("not found"))
			return
		}
		fmt.Fprintf(w, `{"s":%q}`, v)
	}))
	defer srv.Close()

	h := start(t, fmt.Sprintf(`
targets:
  hook:
    type: exec
    command: [%q, "{{.Kind}}", "{{.State.s}}", "{{.Summary}}"]
`, hookPath))

	// (a) Post-baseline watch: a -> b, then 404 error (carries last state "b"),
	// then recovery to c (b -> c delivers with zero head-of-line blocking).
	w1 := h.watch(api.WatchSpec{Kind: "http.json", Ref: srv.URL + "/live", Fields: map[string]string{"s": "s"}, Target: "hook", Interval: "20ms"})
	mu.Lock()
	val = "b"
	mu.Unlock()
	eventually(t, "a -> b delivered", func() bool { return len(readLines()) == 1 })
	if line := readLines()[0]; !strings.HasPrefix(line, "substantive|b|") {
		t.Fatalf("first delivery = %q, want substantive|b|...", line)
	}

	mu.Lock()
	mode = "404"
	mu.Unlock()
	eventually(t, "404 error wake delivered with preserved state b", func() bool { return len(readLines()) == 2 })
	if line := readLines()[1]; !strings.HasPrefix(line, "error|b|") || !strings.Contains(line, "poll error:") {
		t.Fatalf("error delivery = %q, want error|b|...poll error:...", line)
	}

	mu.Lock()
	mode, val = "ok", "c"
	mu.Unlock()
	eventually(t, "recovery b -> c delivered without head-of-line block", func() bool { return len(readLines()) == 3 })
	if line := readLines()[2]; !strings.HasPrefix(line, "substantive|c|") || !strings.Contains(line, "s b -> c") {
		t.Fatalf("recovery delivery = %q, want substantive|c|...s b -> c", line)
	}
	_ = w1

	// (b) --no-verify watch failing 404 on poll #1 (no snapshot yet):
	// kind:"error" wake still renders cleanly with "" for {{.State.s}} and does
	// not get stuck pending/dead in the outbox.
	h.watchNoVerify(api.WatchSpec{Kind: "http.json", Ref: srv.URL + "/missing", Fields: map[string]string{"s": "s"}, Target: "hook", Interval: "20ms"})
	eventually(t, "no-verify 404 error wake delivered", func() bool { return len(readLines()) == 4 })
	if line := readLines()[3]; !strings.HasPrefix(line, "error||") || !strings.Contains(line, "poll error:") {
		t.Fatalf("no-verify error delivery = %q, want error||...poll error:...", line)
	}

	pending, _, err := h.client.OutboxPage(context.Background(), "pending", api.Page{Limit: 50})
	if err != nil {
		t.Fatal(err)
	}
	dead, _, err := h.client.OutboxPage(context.Background(), "dead", api.Page{Limit: 50})
	if err != nil {
		t.Fatal(err)
	}
	if len(pending) != 0 || len(dead) != 0 {
		t.Fatalf("outbox left stuck rows: pending=%+v dead=%+v", pending, dead)
	}
}

// Not parallel: it measures how long the shutdown takes.
func TestRegistrationVerificationCancelsOnDaemonShutdown(t *testing.T) {
	arrived := make(chan struct{}, 1)
	release := make(chan struct{})
	releaseOnce := sync.OnceFunc(func() { close(release) })
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case arrived <- struct{}{}:
		default:
		}
		select {
		case <-r.Context().Done():
		case <-release:
		}
	}))
	defer srv.Close()
	defer releaseOnce()

	h := start(t, "targets:\n  a: {type: exec, command: [\"true\"]}\n")
	regErr := make(chan error, 1)
	go func() {
		_, err := h.client.AddWatch(context.Background(),
			api.WatchSpec{Kind: "http.json", Ref: srv.URL, Fields: map[string]string{"s": "s"}, Target: "a"}, api.AddWatchOptions{})
		regErr <- err
	}()
	<-arrived

	started := time.Now()
	h.stop()
	if elapsed := time.Since(started); elapsed > 3*time.Second {
		t.Fatalf("daemon shutdown waited %s for in-flight verification poll", elapsed)
	}
	if err := <-regErr; err == nil {
		t.Fatal("registration succeeded despite daemon shutdown during verification")
	}
}

func TestConfigWatchesStaggerOnStartup(t *testing.T) {
	t.Parallel()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte(`{"s":"ok"}`))
	}))
	defer srv.Close()

	base := time.Date(2026, 12, 19, 8, 0, 0, 0, time.UTC)
	opts := quiet()
	opts.Now = func() time.Time { return base }
	cfgPath := filepath.Join(t.TempDir(), "rouse.yaml")
	if err := os.WriteFile(cfgPath, []byte(fmt.Sprintf(`
targets:
  a: {type: exec, command: ["true"]}
watches:
  - {id: w1, kind: http.json, ref: %s/1, fields: {s: s}, target: a, interval: 5m}
  - {id: w2, kind: http.json, ref: %s/2, fields: {s: s}, target: a, interval: 5m}
  - {id: w3, kind: http.json, ref: %s/3, fields: {s: s}, target: a, interval: 5m}
  - {id: w4, kind: http.json, ref: %s/4, fields: {s: s}, target: a, interval: 5m}
`, srv.URL, srv.URL, srv.URL, srv.URL)), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := LoadConfig(cfgPath)
	if err != nil {
		t.Fatal(err)
	}
	cfg.DB = filepath.Join(t.TempDir(), "rouse.db")
	d, err := New(cfg, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()

	seen := map[time.Time]string{}
	for _, id := range []string{"w1", "w2", "w3", "w4"} {
		w, err := d.store.Watch(context.Background(), id)
		if err != nil {
			t.Fatal(err)
		}
		if prev, dup := seen[w.NextPollAt]; dup {
			t.Fatalf("config watches %s and %s scheduled in lockstep at %v", prev, id, w.NextPollAt)
		}
		if d := w.NextPollAt.Sub(base); d < 0 || d >= 5*time.Minute {
			t.Fatalf("watch %s offset %s outside [0, 5m)", id, d)
		}
		seen[w.NextPollAt] = id
	}
}

// Regression test: outbox.created_at and events.created_at for poll-driven
// transitions must be stamped when the poll completes and enqueues the wake,
// not backdated to poll start before network I/O ran. watches.last_poll_at
// must still reflect poll start.
func TestPollOutboxCreatedAtExcludesPollFetchDuration(t *testing.T) {
	t.Parallel()
	const simulatedFetch = 10 * time.Second
	var mu sync.Mutex
	clock := time.Date(2026, 12, 21, 3, 0, 0, 0, time.UTC)
	val := "v1"
	now := func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return clock
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		clock = clock.Add(simulatedFetch)
		v := val
		mu.Unlock()
		fmt.Fprintf(w, `{"status":%q}`, v)
	}))
	defer srv.Close()

	agent := newWakeRecorder(t)
	opts := quiet()
	opts.Now = now
	h := startIn(t, t.TempDir(), fmt.Sprintf(`
targets:
  agent: {type: webhook, url: %s}
`, agent.srv.URL), opts)

	// 1. Initial verify poll that immediately emits (emit_initial=true):
	// watches.last_poll_at is stamped at poll start, while outbox.created_at is
	// stamped post-fetch (excluding the simulated 10s fetch duration).
	initStart := now()
	emitInit := true
	w1 := h.watch(api.WatchSpec{
		Kind: "http.json", Ref: srv.URL + "/init", Fields: map[string]string{"status": "status"},
		Target: "agent", Interval: "1h", Policy: api.PolicySpec{EmitInitial: &emitInit},
	})
	var rows []api.OutboxRow
	eventually(t, "initial wake recorded delivered", func() bool {
		var err error
		rows, _, err = h.client.OutboxPage(context.Background(), store.Delivered, api.Page{Limit: 10})
		return err == nil && len(rows) == 1
	})
	if !w1.LastPollAt.Equal(initStart) {
		t.Fatalf("initial watch last_poll_at = %v, want poll start %v", w1.LastPollAt, initStart)
	}
	wantInitCreated := initStart.Add(simulatedFetch)
	if !rows[0].CreatedAt.Equal(wantInitCreated) {
		t.Fatalf("initial outbox created_at = %v, want post-fetch %v (backdated by %s)",
			rows[0].CreatedAt, wantInitCreated, wantInitCreated.Sub(rows[0].CreatedAt))
	}
	if lag := rows[0].DeliveredAt.Sub(rows[0].CreatedAt); lag != 0 {
		t.Fatalf("initial poll outbox lag = %s, want 0 (created=%v delivered=%v)", lag, rows[0].CreatedAt, rows[0].DeliveredAt)
	}

	// 2. Subsequent background poll transition:
	// watches.last_poll_at stays at poll start, while outbox.created_at is post-fetch.
	w2 := h.watch(api.WatchSpec{
		Kind: "http.json", Ref: srv.URL + "/poll", Fields: map[string]string{"status": "status"},
		Target: "agent", Interval: "1m",
	})
	mu.Lock()
	val = "v2"
	clock = clock.Add(2 * time.Minute)
	pollStart := clock
	mu.Unlock()
	signal(h.d.pollWake)

	eventually(t, "poll transition wake recorded delivered", func() bool {
		var err error
		rows, _, err = h.client.OutboxPage(context.Background(), store.Delivered, api.Page{Limit: 10})
		return err == nil && len(rows) == 2
	})
	// Newest row is rows[0].
	pollRow := rows[0]
	w2After := h.get(w2.ID)
	if !w2After.LastPollAt.Equal(pollStart) {
		t.Fatalf("watch last_poll_at = %v, want poll start %v", w2After.LastPollAt, pollStart)
	}
	wantPollCreated := pollStart.Add(simulatedFetch)
	if !pollRow.CreatedAt.Equal(wantPollCreated) {
		t.Fatalf("poll outbox created_at = %v, want post-fetch %v (backdated by %s)",
			pollRow.CreatedAt, wantPollCreated, wantPollCreated.Sub(pollRow.CreatedAt))
	}
	if lag := pollRow.DeliveredAt.Sub(pollRow.CreatedAt); lag != 0 {
		t.Fatalf("poll outbox lag = %s, want 0 (created=%v delivered=%v)", lag, pollRow.CreatedAt, pollRow.DeliveredAt)
	}
}

func TestAPIWatchesStatusFilter(t *testing.T) {
	t.Parallel()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/done" {
			w.Write([]byte(`{"s":"done"}`))
			return
		}
		w.Write([]byte(`{"s":"open"}`))
	}))
	defer srv.Close()

	h := start(t, "targets:\n  a: {type: exec, command: [\"true\"]}\n")
	active := h.watch(api.WatchSpec{
		Kind: "http.json", Ref: srv.URL + "/open", ExternalRef: "grp",
		Fields: map[string]string{"s": "s"}, Target: "a", Interval: "1h",
	})
	completed := h.watch(api.WatchSpec{
		Kind: "http.json", Ref: srv.URL + "/done", ExternalRef: "grp",
		Fields: map[string]string{"s": "s"}, Target: "a", Interval: "1h",
		Policy: api.PolicySpec{AutoComplete: transition.Match{"s": {In: []string{"done"}}}},
	})
	expired := h.watch(api.WatchSpec{
		Kind: "http.json", Ref: srv.URL + "/exp", ExternalRef: "other",
		Fields: map[string]string{"s": "s"}, Target: "a", Interval: "1h", TTL: "80ms",
	})
	eventually(t, "expired watch retired", func() bool { return h.get(expired.ID).Status == store.Expired })

	ctx := context.Background()
	check := func(opts api.WatchListOptions, wantIDs ...string) {
		t.Helper()
		ws, err := h.client.WatchesFiltered(ctx, opts)
		if err != nil {
			t.Fatalf("WatchesFiltered(%+v): %v", opts, err)
		}
		var got []string
		for _, w := range ws {
			got = append(got, w.ID)
		}
		if !slices.Equal(got, wantIDs) {
			t.Fatalf("WatchesFiltered(%+v) = %v, want %v", opts, got, wantIDs)
		}
	}
	check(api.WatchListOptions{}, active.ID, completed.ID, expired.ID)
	check(api.WatchListOptions{Status: store.Active}, active.ID)
	check(api.WatchListOptions{Status: store.Completed}, completed.ID)
	check(api.WatchListOptions{Status: store.Expired}, expired.ID)
	check(api.WatchListOptions{Ref: "grp"}, active.ID, completed.ID)
	check(api.WatchListOptions{Ref: "grp", Status: store.Active}, active.ID)
	check(api.WatchListOptions{Ref: "grp", Status: store.Completed}, completed.ID)
	check(api.WatchListOptions{Ref: "grp", Status: store.Expired})

	_, err := h.client.WatchesFiltered(ctx, api.WatchListOptions{Status: "bogus"})
	var apiErr *api.APIError
	if !errors.As(err, &apiErr) || apiErr.Code != http.StatusBadRequest {
		t.Fatalf("invalid status: err = %v, want 400", err)
	}
}
