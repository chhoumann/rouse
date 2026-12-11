package daemon

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/chhoumann/rouse/internal/api"
	"github.com/chhoumann/rouse/internal/fakegithub"
	"github.com/chhoumann/rouse/internal/target"
)

// wakeRecorder is a webhook target that can be taken down and brought back.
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

type harness struct {
	t      *testing.T
	d      *Daemon
	client *api.Client
	base   string
}

// start writes cfgYAML to a temp rouse.yaml, loads it the way `rouse serve`
// does, and serves on a loopback port and a Unix socket.
func start(t *testing.T, cfgYAML string) *harness {
	t.Helper()
	dir := t.TempDir()
	// macOS caps Unix socket paths at 104 bytes; t.TempDir paths run longer.
	sockDir, err := os.MkdirTemp("", "rouse")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(sockDir) })
	cfgYAML += fmt.Sprintf("\ndb: %s\nunix_socket: %s\nlisten: 127.0.0.1:0\n", filepath.Join(dir, "rouse.db"), filepath.Join(sockDir, "s"))
	path := filepath.Join(dir, "rouse.yaml")
	if err := os.WriteFile(path, []byte(cfgYAML), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := LoadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	d, err := New(cfg, Options{Version: "test", Log: slog.New(slog.DiscardHandler), BackoffBase: 50 * time.Millisecond, BackoffMax: 200 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	if err := d.Listen(); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- d.Serve(ctx) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("serve: %v", err)
		}
	})
	return &harness{t: t, d: d, client: api.NewClient("", "", cfg.UnixSocket), base: "http://" + d.HTTPAddr()}
}

func (h *harness) events(subject string) []api.Event {
	h.t.Helper()
	var out []api.Event
	if err := h.client.Do(context.Background(), "GET", "/api/v1/events", map[string][]string{"subject": {subject}, "limit": {"1000"}}, nil, &out); err != nil {
		h.t.Fatal(err)
	}
	// newest first from the API; oldest first is easier to assert on.
	for i, j := 0, len(out)-1; i < j; i, j = i+1, j-1 {
		out[i], out[j] = out[j], out[i]
	}
	return out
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

func summaries(events []api.Event) []string {
	var out []string
	for _, e := range events {
		out = append(out, e.Kind+": "+e.Summary)
	}
	return out
}

// TestForkPRWatch drives a fork PR through its life against a fake GitHub:
// 304 polls, maintainer approval needed, a bot ack, a comment storm, a new
// push and the merge.
func TestForkPRWatch(t *testing.T) {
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
	t.Setenv("GITHUB_TOKEN", "test-token")

	var watch api.Watch
	err := h.client.Do(context.Background(), "POST", "/api/v1/watches", nil, api.WatchSpec{
		Kind: "github.pr", Ref: "acme/app#7", Target: "agent", Interval: "20ms", OnceDone: true,
		Args: map[string]string{"session": "s-1"},
	}, &watch)
	if err != nil {
		t.Fatal(err)
	}
	subject := "github.pr:acme/app#7"
	if watch.Subject != subject {
		t.Fatalf("subject = %q", watch.Subject)
	}

	// polled waits until a poll that started after the last change has fully
	// applied: polls of one watch never overlap, so two more pull fetches
	// means the first of them finished.
	polled := func() {
		n := gh.PullFetches()
		eventually(t, "two more polls", func() bool { return gh.PullFetches() >= n+2 })
	}

	polled()
	polled()
	if n := gh.NotModified(); n == 0 {
		t.Fatal("unchanged polls got no 304s")
	}
	if ev := h.events(subject); len(ev) != 0 {
		t.Fatalf("baseline polls woke: %v", summaries(ev))
	}

	gh.SetPR("acme/app#7", func(p *fakegithub.PR) {
		p.WorkflowRuns = []fakegithub.Check{{Name: "CI", Status: "completed", Conclusion: "action_required"}}
	})
	polled()
	gh.SetPR("acme/app#7", func(p *fakegithub.PR) {
		p.Comments = append(p.Comments, fakegithub.Comment{ID: 1, User: "coderabbitai[bot]", Body: "Review triggered."})
	})
	polled()
	for i := range 5 {
		gh.SetPR("acme/app#7", func(p *fakegithub.PR) {
			p.Comments = append(p.Comments, fakegithub.Comment{ID: int64(10 + i), User: "maintainer", Body: fmt.Sprintf("nit %d", i)})
		})
		polled()
	}
	gh.SetPR("acme/app#7", func(p *fakegithub.PR) {
		p.HeadSHA = "b2"
		p.WorkflowRuns = []fakegithub.Check{{Name: "CI", Status: "completed", Conclusion: "success"}}
	})
	polled()
	gh.SetPR("acme/app#7", func(p *fakegithub.PR) {
		p.Comments = append(p.Comments, fakegithub.Comment{ID: 99, User: "maintainer", Body: "lgtm"})
	})
	polled()
	gh.SetPR("acme/app#7", func(p *fakegithub.PR) { p.State, p.Merged = "closed", true })
	eventually(t, "the watch to complete", func() bool {
		var w api.Watch
		h.client.Do(context.Background(), "GET", "/api/v1/watches/"+watch.ID, nil, nil, &w)
		return w.Status == "completed"
	})

	want := []string{
		"substantive: github.pr:acme/app#7: checks changed, checks_state none -> action_required",
		"noisy: github.pr:acme/app#7: comments changed (noisy wake 1)",
		"noisy: github.pr:acme/app#7: comments changed (noisy wake 2)",
		"substantive: github.pr:acme/app#7: checks changed, checks_state action_required -> success, head_sha a1 -> b2",
		"noisy: github.pr:acme/app#7: comments changed (noisy wake 1)",
		"substantive: github.pr:acme/app#7: state open -> merged (completed)",
	}
	got := summaries(h.events(subject))
	if strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Fatalf("events:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}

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

// TestAlertRoute sends Lookout-style alerts through an HMAC-signed route:
// firing wakes, a replayed delivery and a reminder do not, resolved does.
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
	var routes []api.Route
	h.client.Do(context.Background(), "GET", "/api/v1/routes", nil, nil, &routes)
	if len(routes) != 1 || routes[0].Deliveries != 3 || routes[0].Duplicates != 1 {
		t.Fatalf("routes = %+v", routes)
	}
}

// TestOfflineTargetGetsOneCoalescedWake: the target is down (a laptop
// asleep) while transitions pile up; when it returns it gets one wake with
// the latest state and the backlog summarized.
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
		var rows []api.OutboxRow
		h.client.Do(context.Background(), "GET", "/api/v1/outbox", map[string][]string{"status": {"pending"}}, nil, &rows)
		return len(rows) == 3 && rows[2].Attempts >= 1 && rows[2].LastError != ""
	})

	laptop.setDown(false)
	eventually(t, "the coalesced wake", func() bool { return len(laptop.got()) == 1 })
	time.Sleep(300 * time.Millisecond)
	wakes := laptop.got()
	if len(wakes) != 1 {
		t.Fatalf("got %d wakes, want 1", len(wakes))
	}
	if w := wakes[0]; w.Count != 3 || w.State["version"] != "v3" || len(w.Coalesced) != 2 {
		t.Fatalf("wake = %+v", w)
	}
	var rows []api.OutboxRow
	h.client.Do(context.Background(), "GET", "/api/v1/outbox", map[string][]string{"status": {"delivered"}}, nil, &rows)
	if len(rows) != 3 {
		t.Fatalf("%d rows delivered, want 3", len(rows))
	}
}

func TestAPIOverHTTPNeedsToken(t *testing.T) {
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
