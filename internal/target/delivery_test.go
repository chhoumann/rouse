package target

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/chhoumann/rouse/internal/diagnostic"
)

func TestParseRetryAfter(t *testing.T) {
	now := time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)
	for v, want := range map[string]time.Time{
		"0":                              now,
		"120":                            now.Add(2 * time.Minute),
		" 7 ":                            now.Add(7 * time.Second),
		"604800":                         now.Add(7 * 24 * time.Hour), // No clamp to a day.
		"9223372037":                     now.Add(math.MaxInt64),      // Overflows a time.Duration.
		"99999999999999999999999999":     now.Add(math.MaxInt64),      // Overflows an int64.
		"Fri, 01 Jan 2027 00:00:00 GMT":  time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC),
		"Friday, 01-Jan-27 00:00:00 GMT": time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC),
		"Fri Jan  1 00:00:00 2027":       time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC),
	} {
		if r, ok := parseRetryAfter(v); !ok || !r.Time(now).Equal(want) {
			t.Errorf("%q = %v, %v, want %v", v, r.Time(now), ok, want)
		}
	}
	for _, v := range []string{"", " ", "-1", "+5", "1.5", "5s", "soon", "2027-01-01T00:00:00Z"} {
		if _, ok := parseRetryAfter(v); ok {
			t.Errorf("%q accepted", v)
		}
	}
}

func Test413IsPermanentOnlyWithoutRetryAfter(t *testing.T) {
	for _, tc := range []struct {
		status     int
		retryAfter string
		permanent  bool
		reported   bool
	}{
		{413, "", true, false},
		{413, "soon", true, false},
		{413, "30", false, true},
		{413, "Fri, 01 Jan 2027 00:00:00 GMT", false, true},
		{400, "30", true, true}, // Only a 413 is temporary because of the header.
		{429, "30", false, true},
		{503, "30", false, true},
		{503, "", false, false},
	} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Retry-After", tc.retryAfter)
			w.WriteHeader(tc.status)
		}))
		tg, err := New("bot", Config{Type: "webhook", URL: srv.URL})
		if err != nil {
			t.Fatal(err)
		}
		hop := &Hop{}
		err = tg.Deliver(WithHop(context.Background(), hop), env)
		if _, permanent := errors.AsType[*PermanentError](err); err == nil || permanent != tc.permanent || (hop.RetryAfter != nil) != tc.reported {
			t.Errorf("%d with Retry-After %q: err %v, permanent %v, reported %v", tc.status, tc.retryAfter, err, permanent, hop.RetryAfter)
		}
		srv.Close()
	}
}

func TestNewDelivery(t *testing.T) {
	d, err := NewDelivery(DeliveryConfig{})
	if err != nil || d != (Delivery{}) {
		t.Fatalf("a config without limits = %+v, %v, want none", d, err)
	}
	ctx, cancel := d.WithTimeout(context.Background())
	defer cancel()
	if at, ok := ctx.Deadline(); ok {
		t.Fatalf("no timeout is configured, but the attempt ends at %v", at)
	}
	d, err = NewDelivery(DeliveryConfig{Timeout: "2m", MaxAttempts: 7, RetryDeadline: "48h", BackoffBase: "2s", BackoffMax: "10m", Concurrency: 3})
	if want := (Delivery{2 * time.Minute, 7, 48 * time.Hour, 2 * time.Second, 10 * time.Minute, 3}); err != nil || d != want {
		t.Fatalf("got %+v, %v, want %+v", d, err, want)
	}
	for name, cfg := range map[string]DeliveryConfig{
		"max_attempts": {MaxAttempts: -1}, "concurrency": {Concurrency: -1}, "timeout": {Timeout: "0s"},
		"retry_deadline": {RetryDeadline: "2d"}, "backoff_max": {BackoffMax: "-1s"}, "longer than": {BackoffBase: "2m", BackoffMax: "1m"},
	} {
		if _, err := NewDelivery(cfg); err == nil || !strings.Contains(err.Error(), name) {
			t.Errorf("%+v: err = %v, want one naming %s", cfg, err, name)
		}
	}
}

func TestLongErrorBodyKeepsItsStart(t *testing.T) {
	const cause = "database is locked: retry the migration"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		io.WriteString(w, cause+strings.Repeat(" é", 50<<10))
	}))
	defer srv.Close()
	tg, _ := New("bot", Config{Type: "webhook", URL: srv.URL})
	err := tg.Deliver(context.Background(), env)
	if err == nil {
		t.Fatal("500 counted as delivered")
	}
	msg := err.Error()
	if !strings.Contains(msg, "500 Internal Server Error: "+cause) || !strings.HasSuffix(msg, diagnostic.Truncated) || strings.Count(msg, diagnostic.Truncated) != 1 ||
		len(msg) > diagnostic.Max || len(msg) < diagnostic.Max-4 || !utf8.ValidString(msg) {
		t.Fatalf("%d bytes: %.120q ... %q", len(msg), msg, msg[max(len(msg)-40, 0):])
	}
	if diagnostic.Truncate(msg) != msg {
		t.Fatal("storing the error would cut it again")
	}
}

// A receiver that answers 2xx has the wake. Whatever it does with the rest of
// its answer must not hold up the next one.
func TestAcceptedWakeDoesNotWaitForTheBody(t *testing.T) {
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.(http.Flusher).Flush()
		<-release
	}))
	defer srv.Close()
	defer close(release)
	tg, _ := New("bot", Config{Type: "webhook", URL: srv.URL})
	done := make(chan error, 1)
	go func() { done <- tg.Deliver(context.Background(), env) }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("still waiting for the body of a 200")
	}
}

// After a 101 the body is the connection itself, which no context interrupts.
func TestSwitchingProtocolsFailsWithoutReading(t *testing.T) {
	for name, body := range map[string]string{"empty": "", "8192 bytes": strings.Repeat("x", 8192)} {
		t.Run(name, func(t *testing.T) {
			hungUp := make(chan struct{})
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				io.Copy(io.Discard, r.Body)
				conn, _, err := w.(http.Hijacker).Hijack()
				if err != nil {
					t.Error(err)
					return
				}
				defer conn.Close()
				io.WriteString(conn, "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: x\r\n\r\n"+body)
				conn.Read(make([]byte, 1)) // Held open until the client closes it.
				close(hungUp)
			}))
			defer srv.Close()
			tg, err := New("bot", Config{Type: "webhook", URL: srv.URL, DeliveryConfig: DeliveryConfig{Timeout: "1m"}})
			if err != nil {
				t.Fatal(err)
			}
			hop := &Hop{}
			done := make(chan error, 1)
			go func() { done <- tg.Deliver(WithHop(context.Background(), hop), env) }()
			select {
			case err = <-done:
			case <-time.After(10 * time.Second):
				t.Fatal("Deliver waits for the receiver to close the connection")
			}
			if _, permanent := errors.AsType[*PermanentError](err); err == nil || permanent || hop.HTTPStatus != 101 || !strings.HasSuffix(err.Error(), ": 101 Switching Protocols") {
				t.Errorf("err = %v, permanent %v, status %d, want a 101 to retry", err, permanent, hop.HTTPStatus)
			}
			select {
			case <-hungUp:
			case <-time.After(10 * time.Second):
				t.Fatal("the connection is still open")
			}
		})
	}
}

// An answer without end is not read to its end.
func TestAcceptedWakeDropsAnEndlessBody(t *testing.T) {
	hungUp := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer close(hungUp)
		for chunk := make([]byte, 32<<10); ; {
			if _, err := w.Write(chunk); err != nil {
				return
			}
		}
	}))
	defer srv.Close()
	tg, _ := New("bot", Config{Type: "webhook", URL: srv.URL})
	if err := tg.Deliver(context.Background(), env); err != nil {
		t.Fatal(err)
	}
	select {
	case <-hungUp:
	case <-time.After(10 * time.Second):
		t.Fatal("the connection is still open")
	}
}

func TestWebhookReusesItsConnection(t *testing.T) {
	for _, status := range []int{http.StatusOK, http.StatusServiceUnavailable} {
		var opened atomic.Int32
		srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(status)
			w.(http.Flusher).Flush()
			time.Sleep(time.Millisecond) // The body comes after the status.
			io.WriteString(w, strings.Repeat("x", 100<<10))
		}))
		srv.Config.ConnState = func(_ net.Conn, s http.ConnState) {
			if s == http.StateNew {
				opened.Add(1)
			}
		}
		srv.Start()
		tg, _ := New("bot", Config{Type: "webhook", URL: srv.URL})
		for range 5 {
			if err := tg.Deliver(context.Background(), env); (err == nil) != (status == http.StatusOK) {
				t.Fatal(err)
			}
		}
		// A stalled machine can use up the time to drain once, but not each time.
		if n := opened.Load(); n > 2 {
			t.Errorf("5 deliveries answered %d took %d connections, want 1", status, n)
		}
		srv.Close()
	}
}

// alive reports whether pid runs. A killed orphan may stay a zombie for as long
// as nothing reaps it.
func alive(pid int) bool {
	if syscall.Kill(pid, 0) != nil {
		return false
	}
	stat, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	if err != nil {
		return runtime.GOOS != "linux"
	}
	_, state, _ := strings.Cut(string(stat), ") ")
	return !strings.HasPrefix(state, "Z")
}

func readPID(t *testing.T, path string) int {
	t.Helper()
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
		data, _ := os.ReadFile(path)
		if pid, err := strconv.Atoi(strings.TrimSpace(string(data))); err == nil && strings.HasSuffix(string(data), "\n") {
			t.Cleanup(func() { syscall.Kill(pid, syscall.SIGKILL) })
			return pid
		}
	}
	t.Fatal("the command never started its child")
	return 0
}

// A child that a command starts holds the command's stdout too. Ending the
// command must end both, or the child outlives the wake it was started for.
func TestExecStopKillsTheWholeProcessGroup(t *testing.T) {
	for _, how := range []string{"timeout", "cancel"} {
		t.Run(how, func(t *testing.T) {
			pidFile := filepath.Join(t.TempDir(), "pid")
			cfg := Config{Type: "exec", Command: []string{"sh", "-c", `sleep 300 & echo $! > "$1"; echo waiting; wait`, "sh", pidFile}}
			if how == "timeout" {
				cfg.Timeout = "1s"
			}
			tg, err := New("agent", cfg)
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			done := make(chan error, 1)
			go func() { done <- tg.Deliver(ctx, env) }()
			child := readPID(t, pidFile)
			if how == "cancel" {
				cancel()
			}
			select {
			case err := <-done:
				if err == nil {
					t.Fatal("a killed command counted as delivered")
				}
			case <-time.After(10 * time.Second):
				t.Fatal("Deliver hangs on a pipe the command's child holds")
			}
			for deadline := time.Now().Add(5 * time.Second); alive(child); time.Sleep(5 * time.Millisecond) {
				if time.Now().After(deadline) {
					t.Fatal("the command's child is still running")
				}
			}
		})
	}
}

// The exit code of the command decides, whatever it leaves running with its
// stdin and stdout.
func TestExecDoesNotWaitForABackgroundChild(t *testing.T) {
	big := env
	// More than a pipe holds, and nobody reads it. State is on stdin only: in the
	// environment it would pass what macOS allows in total.
	big.State = map[string]any{"blob": strings.Repeat("s", 1<<20)}
	for _, code := range []int{0, 3} {
		pidFile := filepath.Join(t.TempDir(), "pid")
		tg, err := New("agent", Config{Type: "exec", Command: []string{"sh", "-c", `exec 3<&0; sleep 300 <&3 & echo $! > "$1"; echo last words; exit "$2"`, "sh", pidFile, strconv.Itoa(code)}})
		if err != nil {
			t.Fatal(err)
		}
		done := make(chan error, 1)
		go func() { done <- tg.Deliver(context.Background(), big) }()
		child := readPID(t, pidFile)
		select {
		case err = <-done:
		case <-time.After(10 * time.Second):
			t.Fatal("Deliver waits for the child")
		}
		if (err == nil) != (code == 0) || err != nil && !strings.HasSuffix(err.Error(), "exit status 3: last words") {
			t.Errorf("exit %d: err = %v", code, err)
		}
		if !alive(child) {
			t.Errorf("exit %d: the child that the command left running was killed", code)
		}
	}
}

// What a command printed right before it exited is in the pipe, not yet read.
func TestExecKeepsTheLastOutput(t *testing.T) {
	tg, _ := New("agent", Config{Type: "exec", Command: []string{"sh", "-c", `head -c 60000 /dev/zero | tr '\0' x; echo the cause; exit 1`}})
	for range 50 {
		if err := tg.Deliver(context.Background(), env); err == nil || !strings.HasSuffix(err.Error(), "the cause") {
			t.Fatalf("err = %.200v", err)
		}
	}
}

func TestExecCutsAnOverlongVariableButNotStdin(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("only Linux limits a single variable")
	}
	out := filepath.Join(t.TempDir(), "record.json")
	t.Setenv("HELPER_OUT", out)
	tg, err := New("agent", Config{Type: "exec", Command: []string{os.Args[0]}})
	if err != nil {
		t.Fatal(err)
	}
	limit := 32*os.Getpagesize() - 1
	long := env
	long.Summary = strings.Repeat("é", limit)
	long.Args = map[string]string{"fits": strings.Repeat("a", limit-len("ROUSE_ARG_FITS=")), "over": strings.Repeat("b", limit-len("ROUSE_ARG_OVER=")+1)}
	if err := tg.Deliver(context.Background(), long); err != nil {
		t.Fatalf("a long value failed the delivery: %.200v", err)
	}
	var rec struct {
		Stdin string
		Env   []string
	}
	data, _ := os.ReadFile(out)
	if err := json.Unmarshal(data, &rec); err != nil {
		t.Fatal(err)
	}
	value := func(name string) string {
		i := slices.IndexFunc(rec.Env, func(kv string) bool { return strings.HasPrefix(kv, name+"=") })
		if i < 0 {
			t.Fatalf("no %s", name)
		}
		if len(rec.Env[i]) > limit {
			t.Errorf("%s takes %d bytes", name, len(rec.Env[i]))
		}
		return rec.Env[i][len(name)+1:]
	}
	if v := value("ROUSE_SUMMARY"); !strings.HasSuffix(v, "é"+diagnostic.Truncated) || len(v) < limit-40 {
		t.Errorf("summary of %d bytes ends in %q", len(v), v[len(v)-20:])
	}
	if v := value("ROUSE_ARG_FITS"); v != long.Args["fits"] {
		t.Error("a value that just fits was cut")
	}
	if v := value("ROUSE_ARG_OVER"); !strings.HasSuffix(v, "b"+diagnostic.Truncated) {
		t.Error("a value one byte too long was not cut")
	}
	var got Envelope
	if err := json.Unmarshal([]byte(rec.Stdin), &got); err != nil || got.Summary != long.Summary || got.Args["over"] != long.Args["over"] {
		t.Errorf("stdin does not carry the whole envelope: %v", err)
	}
}

// With no limit on attempts by default, a wake that can never run must not hold
// up those behind it.
func TestExecThatCannotRunIsPermanent(t *testing.T) {
	long := env
	long.Subject = strings.Repeat("x", 8<<20)
	for name, tc := range map[string]struct {
		arg string
		env Envelope
	}{
		"template reads a missing field": {"{{.State.missing}}", env},
		"argument too long for the OS":   {"{{.Subject}}", long},
	} {
		tg, err := New("agent", Config{Type: "exec", Command: []string{"true", tc.arg}})
		if err != nil {
			t.Fatal(err)
		}
		if _, ok := errors.AsType[*PermanentError](tg.Deliver(context.Background(), tc.env)); !ok {
			t.Errorf("%s: not permanent", name)
		}
	}
}

func TestSecretFileOfAnySize(t *testing.T) {
	path := filepath.Join(t.TempDir(), "key")
	want := strings.Repeat("k", 200<<10)
	if err := os.WriteFile(path, []byte(want+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if got, err := resolveSecretRef("file:" + path); err != nil || got != want {
		t.Fatalf("got %d bytes, %v, want %d", len(got), err, len(want))
	}
	// A header still refuses what it cannot carry.
	if err := os.WriteFile(path, []byte("a\nb"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := New("bot", Config{Type: "webhook", URL: "http://x", Bearer: "file:" + path}); err == nil {
		t.Fatal("a bearer token with a newline was accepted")
	}
}

// The summary gives way in an argument that would be too long for the OS, which
// would refuse the command each time. What else the argument holds stays.
func TestExecCutsAnOverlongSummaryArgument(t *testing.T) {
	out := filepath.Join(t.TempDir(), "record.json")
	t.Setenv("HELPER_OUT", out)
	tg, err := New("agent", Config{Type: "exec", Command: []string{os.Args[0], "--text={{.Summary}} {{.Summary}} end", "{{.Kind}}"}})
	if err != nil {
		t.Fatal(err)
	}
	long := env
	long.Summary = strings.Repeat("é", 1<<20)
	if err := tg.Deliver(context.Background(), long); err != nil {
		t.Fatalf("a long summary failed the delivery: %.200v", err)
	}
	var rec struct {
		Argv  []string
		Stdin string
	}
	data, _ := os.ReadFile(out)
	if err := json.Unmarshal(data, &rec); err != nil {
		t.Fatal(err)
	}
	if len(rec.Argv) != 2 || rec.Argv[1] != string(env.Kind) {
		t.Fatalf("%d arguments", len(rec.Argv))
	}
	if text := rec.Argv[0]; len(text) > maxArgString() || len(text) < maxArgString()-100 ||
		!strings.HasPrefix(text, "--text=é") || !strings.HasSuffix(text, "é"+diagnostic.Truncated+" end") {
		t.Errorf("the text takes %d bytes of %d and ends in %q", len(text), maxArgString(), text[len(text)-30:])
	}
	var got Envelope
	if err := json.Unmarshal([]byte(rec.Stdin), &got); err != nil || got.Summary != long.Summary {
		t.Errorf("stdin does not carry the whole summary: %v", err)
	}
}

// However the template spends the summary, the command starts, and the rest of its
// arguments and its stdin are whole.
func TestExecShrinksTheSummaryUntilTheCommandStarts(t *testing.T) {
	repeat := func(arg string, n int) []string { return slices.Repeat([]string{arg}, n) }
	for name, tc := range map[string]struct {
		args    []string
		summary string
	}{
		"quoting expands it":        {[]string{`{{printf "%q" .Summary}}`}, strings.Repeat(`"`, 100_000)},
		"only a part expands":       {[]string{`{{printf "%q" .Summary}}`}, strings.Repeat("a", 60_000) + strings.Repeat("\x01", 60_000)},
		"many arguments":            {repeat("{{.Summary}}", 16), strings.Repeat("é", 100_000)},
		"more than the total limit": {repeat("{{.Summary}}", 100), strings.Repeat("x", 1<<20)},
	} {
		t.Run(name, func(t *testing.T) {
			out := filepath.Join(t.TempDir(), "record.json")
			t.Setenv("HELPER_OUT", out)
			tg, err := New("agent", Config{Type: "exec", Command: append([]string{os.Args[0], "--to={{.Args.session}}"}, tc.args...)})
			if err != nil {
				t.Fatal(err)
			}
			long := env
			long.Summary = tc.summary
			if err := tg.Deliver(context.Background(), long); err != nil {
				t.Fatalf("%.200v", err)
			}
			var rec struct {
				Argv  []string
				Stdin string
			}
			data, _ := os.ReadFile(out)
			if err := json.Unmarshal(data, &rec); err != nil {
				t.Fatal(err)
			}
			if len(rec.Argv) != 1+len(tc.args) || rec.Argv[0] != "--to="+env.Args["session"] {
				t.Fatalf("%d arguments, the first %.100q", len(rec.Argv), rec.Argv[0])
			}
			total := 0
			for _, arg := range rec.Argv[1:] {
				total += len(arg)
				if len(arg) > maxArgString() || !utf8.ValidString(arg) || !strings.Contains(arg, diagnostic.Truncated) {
					t.Errorf("an argument of %d bytes ends in %q", len(arg), arg[max(len(arg)-20, 0):])
				}
			}
			// No more is lost than it takes: one argument fills up, and all of them
			// together take a good part of the usual 2 MiB.
			if want := min(maxArgString()-10, 500_000); total < want {
				t.Errorf("the arguments keep %d bytes, want at least %d", total, want)
			}
			var got Envelope
			if err := json.Unmarshal([]byte(rec.Stdin), &got); err != nil || got.Summary != long.Summary {
				t.Errorf("stdin does not carry the whole summary: %v", err)
			}
		})
	}
}
