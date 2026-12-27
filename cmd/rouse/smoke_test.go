package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/chhoumann/rouse/internal/api"
	"github.com/chhoumann/rouse/internal/fakegithub"
)

func TestBinarySmoke(t *testing.T) {
	if testing.Short() {
		t.Skip("builds and runs the binary")
	}
	dir := t.TempDir()
	bin := filepath.Join(dir, "rouse")
	if out, err := exec.Command("go", "build", "-o", bin, ".").CombinedOutput(); err != nil {
		t.Fatalf("go build: %v\n%s", err, out)
	}
	sockDir, err := os.MkdirTemp("", "rouse")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(sockDir)
	sock := filepath.Join(sockDir, "rouse.sock")

	var mu sync.Mutex
	build, services := "building", `{"api":"up","canary":"up"}`
	ci := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		fmt.Fprintf(w, `{"build":{"status":%q},"services":%s}`, build, services)
	}))
	defer ci.Close()
	gh := fakegithub.New()
	defer gh.Close()
	gh.SetPR("acme/app#7", func(p *fakegithub.PR) { p.HeadSHA = "a1" })

	wakes := filepath.Join(dir, "wakes.jsonl")
	cfg := filepath.Join(dir, "rouse.yaml")
	os.WriteFile(cfg, []byte(fmt.Sprintf(`
github_api_url: %s
targets:
  wake:
    type: exec
    command: [tee, -a, %q]
`, gh.URL, wakes)), 0o600)

	env := append(os.Environ(), "ROUSE_HOME="+dir, "ROUSE_SOCKET="+sock, "GITHUB_TOKEN=test", "ROUSE_URL=", "ROUSE_TOKEN=")
	var serveLog bytes.Buffer
	serve := exec.Command(bin, "serve", "--config", cfg, "--db", filepath.Join(dir, "rouse.db"))
	serve.Env, serve.Stdout, serve.Stderr = env, &serveLog, &serveLog
	if err := serve.Start(); err != nil {
		t.Fatal(err)
	}
	served := make(chan error, 1)
	go func() { served <- serve.Wait() }()
	defer func() {
		serve.Process.Kill()
		if t.Failed() {
			t.Logf("serve log:\n%s", serveLog.String())
		}
	}()

	rouse := func(args ...string) (string, int) {
		t.Helper()
		cmd := exec.Command(bin, args...)
		cmd.Env = env
		out, err := cmd.CombinedOutput()
		var exit *exec.ExitError
		if errors.As(err, &exit) {
			return string(out), exit.ExitCode()
		}
		if err != nil {
			t.Fatal(err)
		}
		return string(out), 0
	}
	stdout := func(args ...string) (string, int) {
		t.Helper()
		cmd := exec.Command(bin, args...)
		cmd.Env = env
		out, err := cmd.Output()
		var exit *exec.ExitError
		if errors.As(err, &exit) {
			return string(out), exit.ExitCode()
		}
		if err != nil {
			t.Fatal(err)
		}
		return string(out), 0
	}
	must := func(args ...string) string {
		t.Helper()
		out, code := rouse(args...)
		if code != 0 {
			t.Fatalf("rouse %s: exit %d\n%s", strings.Join(args, " "), code, out)
		}
		return out
	}
	waitFor := func(what string, cond func() bool) {
		t.Helper()
		deadline := time.Now().Add(20 * time.Second)
		for !cond() {
			if time.Now().After(deadline) {
				t.Fatalf("timed out waiting for %s", what)
			}
			time.Sleep(20 * time.Millisecond)
		}
	}

	waitFor("the daemon to answer", func() bool { _, code := rouse("status"); return code == 0 })

	out := must("watch", "http", ci.URL, "--field", "status=build.status", "--target", "wake", "--interval", "50ms")
	idPattern := regexp.MustCompile(`^(w_[0-9a-f]{32}) watching http\.json:` + regexp.QuoteMeta(ci.URL) + ` -> wake every 50ms\n$`)
	m := idPattern.FindStringSubmatch(out)
	if m == nil {
		t.Fatalf("watch output = %q", out)
	}
	httpID := m[1]
	out = must("watch", "pr", "acme/app#7", "--target", "wake", "--interval", "50ms", "--once-done", "--arg", "session=s-1")
	if !strings.Contains(out, "watching github.pr:acme/app#7 -> wake") {
		t.Fatalf("watch pr output = %q", out)
	}

	out = must("list")
	if !strings.HasPrefix(out, "ID ") || !strings.Contains(out, httpID) || strings.Count(out, "active") != 2 {
		t.Fatalf("list output:\n%s", out)
	}

	waitFor("the first polls", func() bool { return !strings.Contains(must("list"), "never") })
	mu.Lock()
	build = "passed"
	mu.Unlock()
	gh.SetPR("acme/app#7", func(p *fakegithub.PR) { p.State, p.Merged = "closed", true })

	var evs []api.Event
	waitFor("two events", func() bool {
		json.Unmarshal([]byte(must("events", "--json")), &evs)
		return len(evs) == 2
	})
	out = must("events", "--subject", "http.json:"+ci.URL)
	if !strings.Contains(out, "substantive") || !strings.Contains(out, "status building -> passed") {
		t.Fatalf("events output:\n%s", out)
	}

	waitFor("both wakes delivered", func() bool {
		data, _ := os.ReadFile(wakes)
		return bytes.Count(data, []byte(`"event_id"`)) == 2
	})
	data, _ := os.ReadFile(wakes)
	var summaries []string
	for _, line := range strings.SplitAfter(string(data), "\n") {
		if line == "" {
			continue
		}
		var env struct{ Summary string }
		if err := json.Unmarshal([]byte(line), &env); err != nil || !strings.HasSuffix(line, "\n") {
			t.Fatalf("the tee'd wake file is not JSONL: line %q: %v", line, err)
		}
		summaries = append(summaries, env.Summary)
	}
	if !strings.Contains(strings.Join(summaries, "\n"), "github.pr:acme/app#7: state open -> merged (completed)") {
		t.Fatalf("wakes = %q", summaries)
	}

	out = must("status")
	for _, want := range []string{"watches  1 active, 1 completed", "events   2", "folded   0 waiting", "targets  wake", "socket   " + sock} {
		if !strings.Contains(out, want) {
			t.Errorf("status lacks %q:\n%s", want, out)
		}
	}

	if out := must("unwatch", httpID); out != "removed "+httpID+"\n" {
		t.Fatalf("unwatch output = %q", out)
	}
	if out, code := rouse("unwatch", httpID); code != 1 || !strings.Contains(out, "no watch "+httpID) {
		t.Fatalf("second unwatch: exit %d %q", code, out)
	}
	if out, code := rouse("watch", "pr", "not-a-ref", "--target", "wake"); code != 1 || !strings.Contains(out, "owner/repo#number") {
		t.Fatalf("bad ref: exit %d %q", code, out)
	}
	if _, code := rouse("frobnicate"); code != 2 {
		t.Fatalf("unknown command: exit %d, want 2", code)
	}
	for _, args := range [][]string{{"--help"}, {"serve", "--help"}, {"watch", "--help"}, {"watch", "pr", "-h"}, {"watch", "repo", "-h"}, {"list", "--help"}, {"outbox", "retry", "-h"}} {
		if out, code := stdout(args...); code != 0 || !strings.Contains(out, "Usage:") {
			t.Errorf("rouse %s: exit %d, stdout %.60q", strings.Join(args, " "), code, out)
		}
	}
	for _, args := range [][]string{
		{"watch", "pr", "acme/app#7", "--target", "wake", "--field", "a=b"},
		{"watch", "pr", "acme/app#7", "--target", "wake", "--ignore", ".body~x"},
		{"watch", "pr", "acme/app#7", "--target", "wake", "--ignore", "checks.key="},
		{"watch", "pr", "acme/app#7", "--target", "wake", "--ignore", "checks=lint"},
		{"watch", "pr", "acme/app#7", "--target", "wake", "--complete-when", "state="},
		{"watch", "http", ci.URL, "--target", "wake", "--field", "=build.status"},
	} {
		if out, code := rouse(args...); code != 2 {
			t.Errorf("rouse %s: exit %d, want 2\n%s", strings.Join(args, " "), code, out)
		}
	}
	gh.SetPR("acme/app#8", func(p *fakegithub.PR) { p.HeadSHA = "a8" })
	gh.SetPR("acme/app#1", func(p *fakegithub.PR) { p.HeadSHA = "a1" })
	var cleared api.Watch
	json.Unmarshal([]byte(must("watch", "pr", "acme/app#8", "--target", "wake", "--noisy", "", "--complete-when", " state = merged , closed ", "--json")), &cleared)
	if cleared.Spec.Policy.Noisy == nil || len(cleared.Spec.Policy.Noisy) != 0 || strings.Join(cleared.Spec.Policy.AutoComplete["state"].In, "|") != "merged|closed" {
		t.Fatalf("--noisy \"\" and a spaced --complete-when gave policy %+v", cleared.Spec.Policy)
	}
	if out := must("unwatch", cleared.ID, "--json"); !strings.Contains(out, `"removed": true`) {
		t.Fatalf("unwatch --json = %q", out)
	}
	if out := must("watch", "pr", "acme/app#1", "--target", "wake", "--noisy", "checks"); !strings.Contains(out, "watching github.pr:acme/app#1") {
		t.Fatalf("watch pr --noisy checks output = %q", out)
	}
	// Missing PR fails fast at registration, and --no-verify registers immediately.
	if out, code := rouse("watch", "pr", "acme/app#999", "--target", "wake"); code != 1 || !strings.Contains(out, "404") || !strings.Contains(out, "--no-verify") {
		t.Fatalf("watch missing pr: exit %d %q, want exit 1 mentioning 404 and --no-verify", code, out)
	}
	if strings.Contains(must("list"), "acme/app#999") {
		t.Fatal("failed watch registration persisted acme/app#999")
	}
	var unverified api.Watch
	json.Unmarshal([]byte(must("watch", "pr", "acme/app#999", "--target", "wake", "--no-verify", "--interval", "1h", "--json")), &unverified)
	if unverified.Subject != "github.pr:acme/app#999" {
		t.Fatalf("--no-verify watch = %+v", unverified)
	}
	must("unwatch", unverified.ID)

	watchJSON := func(args ...string) api.Watch {
		t.Helper()
		var w api.Watch
		if err := json.Unmarshal([]byte(must(append(args, "--json")...)), &w); err != nil {
			t.Fatal(err)
		}
		return w
	}
	polledAfter := func(id string) {
		t.Helper()
		since := time.Now()
		waitFor("a poll of "+id, func() bool {
			var ws []api.Watch
			json.Unmarshal([]byte(must("list", "--json")), &ws)
			return slices.ContainsFunc(ws, func(w api.Watch) bool { return w.ID == id && w.LastPollAt.After(since) })
		})
	}

	// --quiet "" clears the quiet checks a PR has by default, so one check
	// finishing wakes while checks_state stays pending.
	gh.SetPR("acme/app#20", func(p *fakegithub.PR) {
		p.HeadSHA = "c1"
		p.CheckRuns = []fakegithub.Check{{Name: "lint", Status: "in_progress"}, {Name: "test", Status: "in_progress"}}
	})
	loud := watchJSON("watch", "pr", "acme/app#20", "--target", "wake", "--interval", "50ms", "--quiet", "", "--noisy", " comments ")
	if q, n := loud.Spec.Policy.Quiet, loud.Spec.Policy.Noisy; q == nil || len(q) != 0 || strings.Join(n, ",") != "comments" {
		t.Fatalf(`--quiet "" --noisy " comments " gave quiet %#v, noisy %#v`, q, n)
	}
	polledAfter(loud.ID)
	gh.SetPR("acme/app#20", func(p *fakegithub.PR) {
		p.CheckRuns[0] = fakegithub.Check{Name: "lint", Status: "completed", Conclusion: "success"}
	})
	waitFor("one check finishing to wake", func() bool {
		return strings.Contains(must("events", "--subject", "github.pr:acme/app#20"), "github.pr:acme/app#20: checks changed")
	})
	gh.SetPR("acme/app#21", func(p *fakegithub.PR) { p.HeadSHA = "c21" })
	if p := watchJSON("watch", "pr", "acme/app#21", "--target", "wake", "--quiet", " checks , reviews ", "--noisy", "").Spec.Policy; strings.Join(p.Quiet, ",") != "checks,reviews" || p.Noisy == nil || len(p.Noisy) != 0 {
		t.Fatalf(`--quiet " checks , reviews " --noisy "" gave quiet %#v, noisy %#v`, p.Quiet, p.Noisy)
	}
	if out, code := rouse("watch", "pr", "acme/app#21", "--target", "wake", "--noisy", "checks", "--quiet", "checks"); code != 1 || !strings.Contains(out, "both noisy and quiet") {
		t.Fatalf("checks both noisy and quiet in one watch: exit %d %q", code, out)
	}
	must("watch", "pr", "acme/app#21", "--target", "wake", "--quiet", "comments")

	// --ignore drops map entries by key or by value.
	svc := watchJSON("watch", "http", ci.URL+"/services", "--field", "services=services", "--target", "wake", "--interval", "50ms",
		"--ignore", "services.key=canary", "--ignore", "services.value~^flap")
	if ig := svc.Spec.Policy.Ignore; len(ig) != 2 || ig[0].Match["key"].Equals == nil || *ig[0].Match["key"].Equals != "canary" || ig[1].Match["value"].Regex != "^flap" {
		t.Fatalf("--ignore gave %+v", ig)
	}
	polledAfter(svc.ID)
	mu.Lock()
	services = `{"api":"up","canary":"down","batch":"flapping"}`
	mu.Unlock()
	polledAfter(svc.ID)
	mu.Lock()
	services = `{"api":"down","canary":"down","batch":"flapping"}`
	mu.Unlock()
	polledAfter(svc.ID)
	var svcEvents []api.Event
	json.Unmarshal([]byte(must("events", "--subject", "http.json:"+ci.URL+"/services", "--json")), &svcEvents)
	var tr struct {
		State struct{ Services map[string]string }
	}
	if len(svcEvents) == 1 {
		json.Unmarshal(svcEvents[0].Transition, &tr)
	}
	if len(svcEvents) != 1 || fmt.Sprint(tr.State.Services) != "map[api:down]" {
		t.Fatalf("want one wake, for the api going down, with canary and batch ignored; got %d events: %v", len(svcEvents), svcEvents)
	}

	// watch repo wakes on a new issue and never on the agent's own comment.
	gh.SetRepo("acme/app", func(*fakegithub.Repo) {})
	gh.SetIssue("acme/app#30", func(i *fakegithub.Issue) { i.Title, i.User = "crash", "alice" })
	out = must("watch", "repo", "acme/app", "--target", "wake", "--interval", "50ms", "--arg", "session=s-2",
		"--ignore", "comments.author=me", "--ignore", "reviews.author=me")
	m = regexp.MustCompile(`^(w_[0-9a-f]{32}) watching github\.repo:acme/app -> wake every 50ms\n$`).FindStringSubmatch(out)
	if m == nil {
		t.Fatalf("watch repo output = %q", out)
	}
	polledAfter(m[1])
	gh.SetIssue("acme/app#30", func(i *fakegithub.Issue) {
		i.Comments = append(i.Comments, fakegithub.Comment{ID: 1, User: "me", Body: "looking into it"})
	})
	polledAfter(m[1])
	gh.SetIssue("acme/app#31", func(i *fakegithub.Issue) { i.Title, i.User = "docs typo", "bob" })
	waitFor("the new issue to wake", func() bool {
		return strings.Contains(must("events", "--subject", "github.repo:acme/app"), "github.repo:acme/app: issues changed (+#31)")
	})
	var repoEvents []api.Event
	json.Unmarshal([]byte(must("events", "--subject", "github.repo:acme/app", "--json")), &repoEvents)
	if len(repoEvents) != 1 {
		t.Fatalf("watch repo: want one wake, for the new issue and not the ignored comment; got %d: %v", len(repoEvents), repoEvents)
	}
	waitFor("the repo wake delivered", func() bool {
		data, _ := os.ReadFile(wakes)
		return bytes.Contains(data, []byte(`"summary":"github.repo:acme/app: issues changed (+#31)"`)) && bytes.Contains(data, []byte(`"session":"s-2"`))
	})
	if out, code := rouse("watch", "repo", "acme/app", "--target", "wake", "--once-done"); code != 1 || !strings.Contains(out, "once_done needs policy.auto_complete for github.repo") {
		t.Fatalf("watch repo --once-done: exit %d %q", code, out)
	}
	if out, code := rouse("watch", "repo", "acme/app#1", "--target", "wake"); code != 1 || !strings.Contains(out, "want owner/repo") {
		t.Fatalf("watch repo with a number: exit %d %q", code, out)
	}
	if p := watchJSON("watch", "repo", "acme/app", "--target", "wake", "--complete-when", "workflows_state=success").Spec; p.Kind != "github.repo" || p.Policy.AutoComplete["workflows_state"].In[0] != "success" {
		t.Fatalf("watch repo --complete-when gave %+v", p)
	}

	if out := must("version"); !strings.HasPrefix(out, "rouse ") {
		t.Fatalf("version output = %q", out)
	}

	// In-place interval update via CLI preserves watch ID and updates interval/next_poll_at.
	gh.SetIssue("acme/app#40", func(i *fakegithub.Issue) { i.Title = "slow watch" })
	slow := watchJSON("watch", "issue", "acme/app#40", "--target", "wake", "--interval", "1h")
	var patched api.Watch
	if err := json.Unmarshal([]byte(must("update", slow.ID, "--interval", "50ms", "--json")), &patched); err != nil {
		t.Fatal(err)
	}
	if patched.ID != slow.ID || patched.Spec.Interval != "50ms" {
		t.Fatalf("update --json gave %+v, want id=%s interval=50ms", patched, slow.ID)
	}
	if !strings.Contains(must("show", slow.ID), "interval    50ms") {
		t.Fatalf("show after update did not reflect 50ms:\n%s", must("show", slow.ID))
	}
	gh.SetIssue("acme/app#40", func(i *fakegithub.Issue) { i.Labels = []string{"urgent"} })
	waitFor("updated watch to poll on new 50ms interval", func() bool {
		return strings.Contains(must("events", "--subject", "github.issue:acme/app#40"), "labels changed")
	})
	if out, code := rouse("update", slow.ID, "--interval", "0s"); code != 2 {
		t.Fatalf("update invalid interval: exit %d %q, want 2", code, out)
	}
	must("unwatch", slow.ID)

	var st api.Status
	if err := json.Unmarshal([]byte(must("status", "--json")), &st); err != nil || st.RateLimit.Paused {
		t.Fatalf("status --json = %+v (err %v), want unpaused rate_limit", st, err)
	}

	serve.Process.Signal(syscall.SIGTERM)
	select {
	case err := <-served:
		if err != nil {
			t.Fatalf("serve exited with %v after SIGTERM", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("serve did not stop on SIGTERM")
	}
	if _, err := os.Stat(sock); !os.IsNotExist(err) {
		t.Fatal("socket left behind after shutdown")
	}
}

func TestBinaryWatchPrimitives(t *testing.T) {
	if testing.Short() {
		t.Skip("builds and runs the binary")
	}
	dir := t.TempDir()
	bin := filepath.Join(dir, "rouse")
	if out, err := exec.Command("go", "build", "-o", bin, ".").CombinedOutput(); err != nil {
		t.Fatalf("go build: %v\n%s", err, out)
	}
	sockDir, err := os.MkdirTemp("", "rouse")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(sockDir)
	sock := filepath.Join(sockDir, "rouse.sock")

	var mu sync.Mutex
	jobStatus := "running"
	var ttlPolls, cancelPolls, controlPolls int
	src := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		switch r.URL.Path {
		case "/ttl":
			ttlPolls++
			w.Write([]byte(`{"status":"waiting"}`))
		case "/cancel":
			cancelPolls++
			w.Write([]byte(`{"status":"waiting"}`))
		case "/control":
			controlPolls++
			w.Write([]byte(`{"status":"waiting"}`))
		default:
			fmt.Fprintf(w, `{"status":%q}`, jobStatus)
		}
		mu.Unlock()
	}))
	defer src.Close()
	polls := func(count *int) int {
		mu.Lock()
		defer mu.Unlock()
		return *count
	}

	type cbReq struct {
		path   string
		method string
		auth   string
		sig    string
		idem   string
		kind   string
		ref    string
		body   map[string]any
	}
	var cbMu sync.Mutex
	var cbReqs []cbReq
	cb := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var doc map[string]any
		json.NewDecoder(r.Body).Decode(&doc)
		cbMu.Lock()
		cbReqs = append(cbReqs, cbReq{
			path:   r.URL.Path,
			method: r.Method,
			auth:   r.Header.Get("Authorization"),
			sig:    r.Header.Get("X-Rouse-Signature"),
			idem:   r.Header.Get("Idempotency-Key"),
			kind:   r.Header.Get("X-Rouse-Kind"),
			ref:    r.Header.Get("X-Rouse-Ref"),
			body:   doc,
		})
		cbMu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer cb.Close()

	// Configure operator url_prefix webhook targets in rouse.yaml (one with
	// Bearer+HMAC, one Bearer-only). Standalone inline webhooks stay fail-closed.
	cfg := filepath.Join(dir, "rouse.yaml")
	os.WriteFile(cfg, []byte(fmt.Sprintf(`
targets:
  signed_cb:
    type: webhook
    url_prefix: %s/signed/
    bearer: env:SMOKE_CB_BEARER
    secret: env:SMOKE_CB_HMAC
  bearer_cb:
    type: webhook
    url_prefix: %s/bearer/
    bearer: env:SMOKE_CB_BEARER
`, cb.URL, cb.URL)), 0o600)

	env := append(os.Environ(),
		"ROUSE_HOME="+dir,
		"ROUSE_SOCKET="+sock,
		"ROUSE_URL=",
		"ROUSE_TOKEN=",
		"SMOKE_CB_BEARER=smoke-bearer-tok",
		"SMOKE_CB_HMAC=smoke-hmac-key",
	)
	var serveLog bytes.Buffer
	serve := exec.Command(bin, "serve", "--config", cfg, "--db", filepath.Join(dir, "rouse.db"))
	serve.Env, serve.Stdout, serve.Stderr = env, &serveLog, &serveLog
	if err := serve.Start(); err != nil {
		t.Fatal(err)
	}
	served := make(chan error, 1)
	go func() { served <- serve.Wait() }()
	defer func() {
		serve.Process.Kill()
		if t.Failed() {
			t.Logf("serve log:\n%s", serveLog.String())
		}
	}()

	rouse := func(args ...string) (string, int) {
		t.Helper()
		cmd := exec.Command(bin, args...)
		cmd.Env = env
		out, err := cmd.CombinedOutput()
		var exit *exec.ExitError
		if errors.As(err, &exit) {
			return string(out), exit.ExitCode()
		}
		if err != nil {
			t.Fatal(err)
		}
		return string(out), 0
	}
	must := func(args ...string) string {
		t.Helper()
		out, code := rouse(args...)
		if code != 0 {
			t.Fatalf("rouse %s: exit %d\n%s", strings.Join(args, " "), code, out)
		}
		return out
	}
	waitFor := func(what string, cond func() bool) {
		t.Helper()
		deadline := time.Now().Add(15 * time.Second)
		for !cond() {
			if time.Now().After(deadline) {
				t.Fatalf("timed out waiting for %s", what)
			}
			time.Sleep(20 * time.Millisecond)
		}
	}

	waitFor("daemon ready", func() bool { _, code := rouse("status"); return code == 0 })

	// 0. Unapproved standalone inline webhook without --webhook-target fails closed (exit 1).
	if out, code := rouse("watch", "http", src.URL+"/job", "--field", "status=status", "--webhook-url", cb.URL+"/unapproved"); code != 1 || !strings.Contains(out, "disabled") {
		t.Fatalf("unapproved standalone webhook: exit %d %q", code, out)
	}

	// 1. Operator url_prefix webhook target with --webhook-target, --ref, custom body, no --target.
	var jobWatch api.Watch
	json.Unmarshal([]byte(must("watch", "http", src.URL+"/job",
		"--field", "status=status",
		"--ref", "job-101",
		"--interval", "40ms",
		"--complete-when", "status=passed",
		"--webhook-target", "signed_cb",
		"--webhook-url", cb.URL+"/signed/job",
		"--webhook-body", `{"outcome":"passed","delivery_id":"{{delivery_id}}","ref":"{{ref}}","kind":"{{kind}}"}`,
		"--json")), &jobWatch)

	showOut := must("show", jobWatch.ID)
	if !strings.Contains(showOut, "ref         job-101") || !strings.Contains(showOut, cb.URL+"/signed/job") {
		t.Fatalf("show output:\n%s", showOut)
	}

	mu.Lock()
	jobStatus = "passed"
	mu.Unlock()

	waitFor("job callback delivered", func() bool {
		cbMu.Lock()
		defer cbMu.Unlock()
		return slices.ContainsFunc(cbReqs, func(r cbReq) bool { return r.path == "/signed/job" })
	})

	// 2. TTL watch with Bearer-only target + --webhook-expire-body expires cleanly and stops polling.
	var ttlWatch api.Watch
	json.Unmarshal([]byte(must("watch", "http", src.URL+"/ttl",
		"--field", "status=status",
		"--ref", "ttl-202",
		"--interval", "30ms",
		"--ttl", "200ms",
		"--webhook-target", "bearer_cb",
		"--webhook-url", cb.URL+"/bearer/ttl",
		"--webhook-expire-body", `{"outcome":"expired","delivery_id":"{{delivery_id}}","ref":"{{ref}}"}`,
		"--json")), &ttlWatch)
	if ttlWatch.ExpiresAt.IsZero() {
		t.Fatalf("ttl watch missing expires_at: %+v", ttlWatch)
	}

	waitFor("ttl expire callback delivered", func() bool {
		cbMu.Lock()
		defer cbMu.Unlock()
		return slices.ContainsFunc(cbReqs, func(r cbReq) bool { return r.path == "/bearer/ttl" })
	})
	var ttlAfter api.Watch
	json.Unmarshal([]byte(must("show", ttlWatch.ID, "--json")), &ttlAfter)
	if ttlAfter.Status != "expired" {
		t.Fatalf("ttl watch status = %q, want expired", ttlAfter.Status)
	}
	frozenTTLPolls := polls(&ttlPolls)
	if frozenTTLPolls == 0 {
		t.Fatal("ttl watch never polled")
	}

	// Verify captured callbacks.
	cbMu.Lock()
	for _, r := range cbReqs {
		if r.auth != "Bearer smoke-bearer-tok" || r.idem == "" || r.body["delivery_id"] != r.idem {
			t.Errorf("bad callback %+v", r)
		}
		if r.path == "/signed/job" && (r.sig == "" || r.body["outcome"] != "passed" || r.ref != "job-101") {
			t.Errorf("bad /signed/job callback %+v", r)
		}
		if r.path == "/bearer/ttl" && (r.sig != "" || r.kind != "expired" || r.body["outcome"] != "expired" || r.ref != "ttl-202") {
			t.Errorf("bad /bearer/ttl callback %+v", r)
		}
	}
	cbMu.Unlock()

	// 3. Watch with --ref cancelled via `rouse unwatch --ref`, stops polling, second cancel is idempotent no-op.
	must("watch", "http", src.URL+"/cancel",
		"--field", "status=status",
		"--ref", "cancel-303",
		"--interval", "30ms",
		"--webhook-target", "bearer_cb",
		"--webhook-url", cb.URL+"/bearer/cancel")

	// This watch polls as often as the expired one did, so five polls of it give
	// a poller that did not stop time to show. One poll may have been in flight.
	waitFor("cancel watch polling", func() bool { return polls(&cancelPolls) >= 5 })
	if now := polls(&ttlPolls); now > frozenTTLPolls+1 {
		t.Fatalf("ttl watch kept polling after expiry: %d -> %d", frozenTTLPolls, now)
	}
	var listed []api.Watch
	json.Unmarshal([]byte(must("list", "--ref", "cancel-303", "--json")), &listed)
	if len(listed) != 1 || listed[0].Ref != "cancel-303" {
		t.Fatalf("list --ref cancel-303 = %+v", listed)
	}

	var c1, c2 api.CancelByRefResult
	json.Unmarshal([]byte(must("unwatch", "--ref", "cancel-303", "--json")), &c1)
	if c1.Cancelled != 1 || len(c1.IDs) != 1 {
		t.Fatalf("first unwatch --ref = %+v, want cancelled=1", c1)
	}
	json.Unmarshal([]byte(must("unwatch", "--ref", "cancel-303", "--json")), &c2)
	if c2.Cancelled != 0 || len(c2.IDs) != 0 {
		t.Fatalf("second unwatch --ref = %+v, want cancelled=0", c2)
	}
	frozenCancelPolls := polls(&cancelPolls)
	must("watch", "http", src.URL+"/control",
		"--field", "status=status",
		"--ref", "control",
		"--interval", "30ms",
		"--webhook-target", "bearer_cb",
		"--webhook-url", cb.URL+"/bearer/control")
	waitFor("control watch polling", func() bool { return polls(&controlPolls) >= 5 })
	if now := polls(&cancelPolls); now > frozenCancelPolls+1 {
		t.Fatalf("cancelled watch kept polling: %d -> %d", frozenCancelPolls, now)
	}
	must("unwatch", "--ref", "control")

	// unwatch <id> --if-exists exits 0 on missing watch.
	if out := must("unwatch", "w_missing", "--if-exists", "--json"); !strings.Contains(out, `"removed": false`) {
		t.Fatalf("unwatch --if-exists = %q", out)
	}

	// list --status filters watches by status and rejects unknown statuses.
	var completedList, expiredList, activeList []api.Watch
	json.Unmarshal([]byte(must("list", "--status", "completed", "--json")), &completedList)
	json.Unmarshal([]byte(must("list", "--status", "expired", "--json")), &expiredList)
	json.Unmarshal([]byte(must("list", "--status", "active", "--json")), &activeList)
	if len(completedList) != 1 || completedList[0].ID != jobWatch.ID {
		t.Fatalf("list --status completed = %+v, want [%s]", completedList, jobWatch.ID)
	}
	if len(expiredList) != 1 || expiredList[0].ID != ttlWatch.ID {
		t.Fatalf("list --status expired = %+v, want [%s]", expiredList, ttlWatch.ID)
	}
	if len(activeList) != 0 {
		t.Fatalf("list --status active = %+v, want empty", activeList)
	}
	if out, code := rouse("list", "--status", "bogus"); code != 1 || !strings.Contains(out, "unknown status") {
		t.Fatalf("list --status bogus: exit %d %q", code, out)
	}

	serve.Process.Signal(syscall.SIGTERM)
	select {
	case err := <-served:
		if err != nil {
			t.Fatalf("serve exited with %v after SIGTERM", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("serve did not stop on SIGTERM")
	}
}
