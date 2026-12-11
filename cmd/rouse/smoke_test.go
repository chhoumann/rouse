package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/chhoumann/rouse/internal/api"
	"github.com/chhoumann/rouse/internal/fakegithub"
)

// TestBinarySmoke builds the real rouse binary, runs `rouse serve` on a temp
// database and Unix socket, and drives it with the CLI the way an agent
// would, checking output and exit codes.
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
	build := "building"
	ci := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		fmt.Fprintf(w, `{"build":{"status":%q}}`, build)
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
	idPattern := regexp.MustCompile(`^(w_[0-9a-f]{8}) watching http\.json:` + regexp.QuoteMeta(ci.URL) + ` -> wake every 50ms\n$`)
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
	dec := json.NewDecoder(bytes.NewReader(data))
	var summaries []string
	for {
		var env struct {
			Summary string
			Args    map[string]string
		}
		if err := dec.Decode(&env); errors.Is(err, io.EOF) {
			break
		} else if err != nil {
			t.Fatalf("wake file: %v\n%s", err, data)
		}
		summaries = append(summaries, env.Summary)
	}
	if !strings.Contains(strings.Join(summaries, "\n"), "github.pr:acme/app#7: state open -> merged (completed)") {
		t.Fatalf("wakes = %q", summaries)
	}

	out = must("status")
	for _, want := range []string{"watches  1 active, 1 completed", "events   2", "targets  wake", "socket   " + sock} {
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
	if out := must("version"); !strings.HasPrefix(out, "rouse ") {
		t.Fatalf("version output = %q", out)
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
