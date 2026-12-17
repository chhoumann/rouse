package target

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/chhoumann/rouse/internal/transition"
)

var env = Envelope{
	EventID: 42, Subject: "acme/app#7", WatchID: "w_1", Target: "agent",
	Args: map[string]string{"session": "s-1; rm -rf /", "pane-id": "p2"}, Summary: "acme/app#7: state open -> merged", Count: 1,
	Transition: transition.Transition{Kind: transition.Substantive, State: map[string]any{"state": "merged"}},
}

func TestMain(m *testing.M) {
	if n, _ := strconv.Atoi(os.Getenv("HELPER_SPEW")); n > 0 {
		chunk := bytes.Repeat([]byte("x"), 1<<16)
		for ; n > 0; n -= len(chunk) {
			os.Stdout.Write(chunk[:min(n, len(chunk))])
		}
		os.Stderr.WriteString("target exploded")
		os.Exit(3)
	}
	if out := os.Getenv("HELPER_OUT"); out != "" {
		stdin, _ := io.ReadAll(os.Stdin)
		var vars []string
		for _, kv := range os.Environ() {
			if strings.HasPrefix(kv, "ROUSE_") {
				vars = append(vars, kv)
			}
		}
		record, _ := json.Marshal(map[string]any{"argv": os.Args[1:], "stdin": string(stdin), "env": vars})
		os.WriteFile(out, record, 0o600)
		if os.Getenv("HELPER_SLEEP") != "" {
			time.Sleep(time.Minute)
		}
		if os.Getenv("HELPER_FAIL") != "" {
			os.Stderr.WriteString("target exploded")
			os.Exit(3)
		}
		os.Exit(0)
	}
	os.Exit(m.Run())
}

func TestExecPassesTemplatedArgvStdinAndEnv(t *testing.T) {
	out := filepath.Join(t.TempDir(), "record.json")
	t.Setenv("HELPER_OUT", out)
	tg, err := New("agent", Config{Type: "exec", Command: []string{os.Args[0], "--to", "{{.Args.session}}", "{{.Summary}}"}})
	if err != nil {
		t.Fatal(err)
	}
	if err := tg.Deliver(context.Background(), env); err != nil {
		t.Fatal(err)
	}
	var rec struct {
		Argv  []string
		Stdin string
		Env   []string
	}
	data, _ := os.ReadFile(out)
	if err := json.Unmarshal(data, &rec); err != nil {
		t.Fatal(err)
	}
	want := []string{"--to", "s-1; rm -rf /", "acme/app#7: state open -> merged"}
	if strings.Join(rec.Argv, "|") != strings.Join(want, "|") {
		t.Fatalf("argv = %q, want %q", rec.Argv, want)
	}
	var got Envelope
	if err := json.Unmarshal([]byte(rec.Stdin), &got); err != nil || got.EventID != 42 || got.State["state"] != "merged" {
		t.Fatalf("stdin = %s", rec.Stdin)
	}
	if strings.Count(rec.Stdin, "\n") != 1 || !strings.HasSuffix(rec.Stdin, "}\n") {
		t.Fatalf("stdin is not one JSON line: %q", rec.Stdin)
	}
	for _, kv := range []string{"ROUSE_EVENT_ID=42", "ROUSE_SUBJECT=acme/app#7", "ROUSE_KIND=substantive", "ROUSE_ARG_PANE_ID=p2"} {
		if !strings.Contains(strings.Join(rec.Env, "\n"), kv) {
			t.Errorf("env lacks %s: %v", kv, rec.Env)
		}
	}
}

// The OS refuses a NUL byte in an argument or environment variable, so a
// value carrying one, such as a summary naming a map key from a JSON
// endpoint, must still deliver.
func TestExecDeliversValuesWithNUL(t *testing.T) {
	out := filepath.Join(t.TempDir(), "record.json")
	t.Setenv("HELPER_OUT", out)
	tg, err := New("agent", Config{Type: "exec", Command: []string{os.Args[0], "{{.Summary}}"}})
	if err != nil {
		t.Fatal(err)
	}
	nul := env
	nul.Subject, nul.Summary, nul.Args = "http.json:x\x00y", "http.json:x\x00y: keys changed (+a\x00b)", map[string]string{"k": "v\x00w"}
	if err := tg.Deliver(context.Background(), nul); err != nil {
		t.Fatalf("a NUL in the envelope failed the delivery: %v", err)
	}
	var rec struct {
		Argv []string
		Env  []string
	}
	data, _ := os.ReadFile(out)
	if err := json.Unmarshal(data, &rec); err != nil {
		t.Fatal(err)
	}
	if want := "http.json:xy: keys changed (+ab)"; len(rec.Argv) != 1 || rec.Argv[0] != want {
		t.Fatalf("argv = %q, want [%q]", rec.Argv, want)
	}
	for _, kv := range []string{"ROUSE_SUBJECT=http.json:xy", "ROUSE_SUMMARY=http.json:xy: keys changed (+ab)", "ROUSE_ARG_K=vw"} {
		if !slices.Contains(rec.Env, kv) {
			t.Errorf("env lacks %s: %q", kv, rec.Env)
		}
	}
}

func TestExecFailuresAndTimeouts(t *testing.T) {
	t.Setenv("HELPER_OUT", filepath.Join(t.TempDir(), "record.json"))
	t.Setenv("HELPER_FAIL", "1")
	tg, _ := New("agent", Config{Type: "exec", Command: []string{os.Args[0]}})
	if err := tg.Deliver(context.Background(), env); err == nil || !strings.Contains(err.Error(), "target exploded") {
		t.Fatalf("failing command: err = %v", err)
	}

	t.Setenv("HELPER_FAIL", "")
	t.Setenv("HELPER_SLEEP", "1")
	tg, _ = New("agent", Config{Type: "exec", Command: []string{os.Args[0]}, Timeout: "200ms"})
	start := time.Now()
	if err := tg.Deliver(context.Background(), env); err == nil || time.Since(start) > 10*time.Second {
		t.Fatalf("hung command: err = %v after %s", err, time.Since(start))
	}

	tg, _ = New("agent", Config{Type: "exec", Command: []string{os.Args[0], "{{.Args.missing}}"}})
	if err := tg.Deliver(context.Background(), env); err == nil {
		t.Fatal("argv template over a missing arg ran")
	}
}

func TestWebhookSignsAndChecksStatus(t *testing.T) {
	t.Setenv("WAKE_SECRET", "k")
	t.Setenv("WAKE_TOKEN", "tok")
	status := http.StatusAccepted
	var gotSig, gotAuth string
	var gotBody []byte
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotSig, gotAuth = r.Header.Get("X-Rouse-Signature"), r.Header.Get("Authorization")
		gotBody, _ = io.ReadAll(r.Body)
		w.WriteHeader(status)
	}))
	defer srv.Close()
	tg, err := New("bot", Config{Type: "webhook", URL: srv.URL, SecretEnv: "WAKE_SECRET", Headers: map[string]string{"Authorization": "Bearer ${WAKE_TOKEN}"}})
	if err != nil {
		t.Fatal(err)
	}
	if err := tg.Deliver(context.Background(), env); err != nil {
		t.Fatal(err)
	}
	mac := hmac.New(sha256.New, []byte("k"))
	mac.Write(gotBody)
	if gotSig != "sha256="+hex.EncodeToString(mac.Sum(nil)) || gotAuth != "Bearer tok" {
		t.Fatalf("signature %q auth %q", gotSig, gotAuth)
	}
	status = http.StatusBadGateway
	if err := tg.Deliver(context.Background(), env); err == nil {
		t.Fatal("502 counted as delivered")
	}
}

func TestNewRejectsBadConfig(t *testing.T) {
	for name, cfg := range map[string]Config{
		"unknown type":   {Type: "sms"},
		"no command":     {Type: "exec"},
		"bad template":   {Type: "exec", Command: []string{"{{.Nope"}},
		"bad url":        {Type: "webhook", URL: "ftp://x"},
		"bad timeout":    {Type: "exec", Command: []string{"true"}, Timeout: "soon"},
		"missing secret": {Type: "webhook", URL: "http://x", SecretEnv: "UNSET_SECRET_ENV"},
		"unset url env":  {Type: "webhook", URL: "${UNSET_TARGET_URL}"},
		"unset hdr env":  {Type: "webhook", URL: "http://x", Headers: map[string]string{"Authorization": "Bearer ${UNSET_TARGET_HDR}"}},
		"templated exe":  {Type: "exec", Command: []string{"{{.Args.bin}}", "x"}},
		"field typo":     {Type: "exec", Command: []string{"true", "{{.Summry}}"}},
	} {
		if _, err := New("x", cfg); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	if _, err := New("x", Config{Type: "webhook", URL: "http://example.com/${UNSET_URL_VAR}"}); err == nil || !strings.Contains(err.Error(), "UNSET_URL_VAR") {
		t.Fatalf("unset url env: err = %v, want error naming UNSET_URL_VAR", err)
	}
	if _, err := New("x", Config{Type: "webhook", URL: "http://example.com", Headers: map[string]string{"Authorization": "Bearer ${UNSET_HDR_VAR}"}}); err == nil || !strings.Contains(err.Error(), "UNSET_HDR_VAR") {
		t.Fatalf("unset header env: err = %v, want error naming UNSET_HDR_VAR", err)
	}
}

func TestValidateArgsNamesMissingArgs(t *testing.T) {
	tg, err := New("orca", Config{Type: "exec", Command: []string{"notify", "--to", "{{.Args.to}}", "{{if .Args.quiet}}-q{{end}}", "{{.Summary}}"}})
	if err != nil {
		t.Fatal(err)
	}
	if err := tg.ValidateArgs(map[string]string{"to": "bot:x"}); err == nil || !strings.Contains(err.Error(), `"quiet"`) {
		t.Fatalf("missing quiet: err = %v", err)
	}
	if err := tg.ValidateArgs(map[string]string{"to": "bot:x", "quiet": ""}); err != nil {
		t.Fatalf("complete args rejected: %v", err)
	}
	hook, _ := New("bot", Config{Type: "webhook", URL: "http://x"})
	if err := hook.ValidateArgs(nil); err != nil {
		t.Fatalf("webhook needs no args: %v", err)
	}
}

// Only the args a command reads on the path its args take are required. An
// arg read with index is optional, and the envelope's state is not known yet.
func TestValidateArgsFollowsTheTemplatePath(t *testing.T) {
	tg, err := New("t", Config{Type: "exec", Command: []string{"notify",
		`{{if eq .Args.mode "a"}}{{.Args.a_opt}}{{else}}{{.Args.b_opt}}{{end}}`,
		`{{with index .Args "quiet"}}-q{{end}}`,
		"{{.State.state}}",
	}})
	if err != nil {
		t.Fatal(err)
	}
	if err := tg.ValidateArgs(map[string]string{"mode": "a", "a_opt": "1"}); err != nil {
		t.Fatalf("mode a with a_opt: %v", err)
	}
	for args, missing := range map[string]string{"a": "a_opt", "b": "b_opt"} {
		if err := tg.ValidateArgs(map[string]string{"mode": args}); err == nil || !strings.Contains(err.Error(), strconv.Quote(missing)) {
			t.Errorf("mode %s without %s: err = %v", args, missing, err)
		}
	}
}

// An arg read through a with block or a variable bound to .Args is still
// required, while a lookup in the state stays unchecked until delivery.
func TestValidateArgsCatchesWithBlockAndAllowsStateLookup(t *testing.T) {
	for _, arg := range []string{"{{with .Args}}{{.to}}{{end}}", "{{$a := .Args}}{{$a.to}}"} {
		tg, err := New("t", Config{Type: "exec", Command: []string{"notify", arg}})
		if err != nil {
			t.Fatal(err)
		}
		if err := tg.ValidateArgs(map[string]string{"other": "1"}); err == nil || !strings.Contains(err.Error(), `"to"`) {
			t.Errorf("%s without to: err = %v", arg, err)
		}
		if err := tg.ValidateArgs(map[string]string{"to": "bot:x"}); err != nil {
			t.Errorf("%s with to: %v", arg, err)
		}
	}
	tg, err := New("t", Config{Type: "exec", Command: []string{"notify", "{{.State.status}}", "{{.Before.status}}"}})
	if err != nil {
		t.Fatal(err)
	}
	if err := tg.ValidateArgs(nil); err != nil {
		t.Errorf("state lookup rejected before delivery: %v", err)
	}
}

func TestValidateArgsCatchesTyposAndArgsAfterState(t *testing.T) {
	// Conditional field typo caught at ValidateArgs.
	tg, err := New("t", Config{Type: "exec", Command: []string{"notify", `{{if eq .Args.mode "a"}}{{.Summry}}{{end}}`}})
	if err != nil {
		t.Fatal(err)
	}
	if err := tg.ValidateArgs(map[string]string{"mode": "a"}); err == nil || !strings.Contains(err.Error(), "Summry") {
		t.Fatalf("conditional typo: err = %v, want error naming Summry", err)
	}

	// .State lookup in the same argv element must not short-circuit checking .Args.
	tg, err = New("t", Config{Type: "exec", Command: []string{"notify", "{{.State.status}} {{.Args.to}}"}})
	if err != nil {
		t.Fatal(err)
	}
	if err := tg.ValidateArgs(nil); err == nil || !strings.Contains(err.Error(), `"to"`) {
		t.Fatalf(".State before .Args.to: err = %v, want error naming to", err)
	}
	if err := tg.ValidateArgs(map[string]string{"to": "bot:x"}); err != nil {
		t.Fatalf(".State before .Args.to with arg supplied: %v", err)
	}
}

func TestExecOutputIsBounded(t *testing.T) {
	const spew = 64 << 20
	t.Setenv("HELPER_SPEW", strconv.Itoa(spew))
	tg, _ := New("agent", Config{Type: "exec", Command: []string{os.Args[0]}, Timeout: "1m"})
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	err := tg.Deliver(context.Background(), env)
	runtime.ReadMemStats(&after)
	if err == nil || !strings.HasSuffix(err.Error(), "target exploded") || len(err.Error()) > 2*tailMax {
		t.Fatalf("err = %.200q", err)
	}
	if grew := after.TotalAlloc - before.TotalAlloc; grew > spew/4 {
		t.Fatalf("delivering a command with %d MiB of output allocated %d MiB: output is not bounded", spew>>20, grew>>20)
	}
}

func TestWebhookRefusesRedirects(t *testing.T) {
	var reached atomic.Int32
	other := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { reached.Add(1) }))
	defer other.Close()
	for _, code := range []int{http.StatusFound, http.StatusTemporaryRedirect} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Redirect(w, r, other.URL, code)
		}))
		tg, _ := New("bot", Config{Type: "webhook", URL: srv.URL})
		if err := tg.Deliver(context.Background(), env); err == nil {
			t.Errorf("a %d redirect counted as delivered", code)
		}
		srv.Close()
	}
	if reached.Load() != 0 {
		t.Fatalf("a redirect carried the wake to another origin %d times", reached.Load())
	}
}

func TestWebhookErrorsHideSecrets(t *testing.T) {
	t.Setenv("WAKE_TOKEN", "t0ken-abc")
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
		w.Write([]byte("rejected " + r.Header.Get("Authorization") + " at " + r.URL.String()))
	}))
	defer srv.Close()
	tg, _ := New("bot", Config{Type: "webhook", URL: srv.URL + "/hook?key=s1gned", Headers: map[string]string{"Authorization": "Bearer ${WAKE_TOKEN}"}})
	err := tg.Deliver(context.Background(), env)
	if err == nil {
		t.Fatal("401 counted as delivered")
	}
	for _, secret := range []string{"t0ken-abc", "s1gned"} {
		if strings.Contains(err.Error(), secret) {
			t.Errorf("error %q quotes %q", err, secret)
		}
	}
}

func TestErrorEnvelopeDeliversToExecAndWebhook(t *testing.T) {
	errEnv := Envelope{
		EventID: 99, Subject: "github.pr:acme/app#7", WatchID: "w_err", Target: "agent",
		Args:    map[string]string{"session": "s-1", "thread": "t-1"},
		Summary: "github.pr:acme/app#7: poll error: GET https://api.github.com/repos/acme/app/pulls/7: 404 Not Found",
		Count:   1,
		Transition: transition.Transition{
			Kind:  transition.Error,
			State: map[string]any{},
			Error: "GET https://api.github.com/repos/acme/app/pulls/7: 404 Not Found",
			At:    time.Date(2026, 12, 17, 7, 0, 0, 0, time.UTC),
		},
	}

	out := filepath.Join(t.TempDir(), "record.json")
	t.Setenv("HELPER_OUT", out)
	tg, err := New("agent", Config{
		Type:    "exec",
		Command: []string{os.Args[0], "--id={{.Args.session}}", "--kind={{.Kind}}", "--subject={{.Subject}}", "--text=rouse: {{.Summary}}", "--err={{.Error}}"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := tg.Deliver(context.Background(), errEnv); err != nil {
		t.Fatalf("exec deliver error envelope: %v", err)
	}
	var rec struct {
		Argv  []string
		Stdin string
		Env   []string
	}
	data, _ := os.ReadFile(out)
	if err := json.Unmarshal(data, &rec); err != nil {
		t.Fatal(err)
	}
	wantArgv := []string{
		"--id=s-1",
		"--kind=error",
		"--subject=github.pr:acme/app#7",
		"--text=rouse: " + errEnv.Summary,
		"--err=" + errEnv.Error,
	}
	if !slices.Equal(rec.Argv, wantArgv) {
		t.Fatalf("argv = %q, want %q", rec.Argv, wantArgv)
	}
	if !slices.Contains(rec.Env, "ROUSE_KIND=error") || !slices.Contains(rec.Env, "ROUSE_SUMMARY="+errEnv.Summary) {
		t.Fatalf("env = %q", rec.Env)
	}
	var got Envelope
	if err := json.Unmarshal([]byte(rec.Stdin), &got); err != nil {
		t.Fatalf("stdin unmarshal: %v (%s)", err, rec.Stdin)
	}
	if got.Kind != transition.Error || got.Error != errEnv.Error || got.Subject != errEnv.Subject {
		t.Fatalf("stdin envelope = %+v", got)
	}

	var webhookBody []byte
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		webhookBody, _ = io.ReadAll(r.Body)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()
	hook, err := New("bot", Config{Type: "webhook", URL: srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	if err := hook.Deliver(context.Background(), errEnv); err != nil {
		t.Fatalf("webhook deliver error envelope: %v", err)
	}
	var gotHook Envelope
	if err := json.Unmarshal(webhookBody, &gotHook); err != nil {
		t.Fatalf("webhook body unmarshal: %v (%s)", err, webhookBody)
	}
	if gotHook.Kind != transition.Error || gotHook.Error != errEnv.Error || gotHook.Summary != errEnv.Summary {
		t.Fatalf("webhook envelope = %+v", gotHook)
	}
}

func TestErrorEnvelopeRendersMissingStateKeysAsEmptyWithoutRelaxingNormalOrArgs(t *testing.T) {
	out := filepath.Join(t.TempDir(), "record.json")
	t.Setenv("HELPER_OUT", out)
	tg, err := New("agent", Config{
		Type:    "exec",
		Command: []string{os.Args[0], "--to={{.Args.to}}", "--s={{.State.s}}", "--nested={{.State.nested.k}}", "--before={{.Before.s}}", "--kind={{.Kind}}"},
	})
	if err != nil {
		t.Fatal(err)
	}
	readRec := func() (argv []string, stdin string) {
		t.Helper()
		var rec struct {
			Argv  []string
			Stdin string
		}
		data, err := os.ReadFile(out)
		if err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(data, &rec); err != nil {
			t.Fatal(err)
		}
		return rec.Argv, rec.Stdin
	}

	// Kind=error with populated State preserves State.s and renders missing nested/before as "".
	popErr := Envelope{
		EventID: 1, Subject: "http.json:http://x", WatchID: "w_1", Target: "agent",
		Args: map[string]string{"to": "me"}, Summary: "http.json:http://x: poll error: 404", Count: 1,
		Transition: transition.Transition{Kind: transition.Error, State: map[string]any{"s": "b"}, Error: "404"},
	}
	if err := tg.Deliver(context.Background(), popErr); err != nil {
		t.Fatalf("deliver populated error envelope: %v", err)
	}
	argv, _ := readRec()
	if want := []string{"--to=me", "--s=b", "--nested=", "--before=", "--kind=error"}; !slices.Equal(argv, want) {
		t.Fatalf("populated error argv = %q, want %q", argv, want)
	}

	// Kind=error with empty State (e.g. --no-verify watch failing on poll #1)
	// renders missing state keys as "" while keeping stdin JSON state as {}.
	emptyErr := popErr
	emptyErr.State = map[string]any{}
	if err := tg.Deliver(context.Background(), emptyErr); err != nil {
		t.Fatalf("deliver empty-state error envelope: %v", err)
	}
	argv, stdin := readRec()
	if want := []string{"--to=me", "--s=", "--nested=", "--before=", "--kind=error"}; !slices.Equal(argv, want) {
		t.Fatalf("empty-state error argv = %q, want %q", argv, want)
	}
	if !strings.Contains(stdin, `"state":{}`) {
		t.Fatalf("stdin JSON should keep unmodified empty state, got: %s", stdin)
	}

	// Kind=error still rejects missing required .Args keys.
	missingArg := emptyErr
	missingArg.Args = map[string]string{}
	if err := tg.Deliver(context.Background(), missingArg); err == nil || !strings.Contains(err.Error(), `"to"`) {
		t.Fatalf("error envelope missing .Args.to: err = %v, want missing key error", err)
	}

	// Normal substantive transitions keep strict missingkey=error on .State.
	normalMissing := Envelope{
		EventID: 2, Subject: "http.json:http://x", WatchID: "w_1", Target: "agent",
		Args: map[string]string{"to": "me"}, Summary: "http.json:http://x: changed", Count: 1,
		Transition: transition.Transition{Kind: transition.Substantive, State: map[string]any{}},
	}
	if err := tg.Deliver(context.Background(), normalMissing); err == nil || !strings.Contains(err.Error(), `"s"`) {
		t.Fatalf("substantive envelope missing .State.s: err = %v, want missingkey=error", err)
	}
}
