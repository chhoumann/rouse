package target

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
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

	"github.com/chhoumann/rouse/internal/diagnostic"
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
			if strings.HasPrefix(kv, "ROUSE_") || strings.HasPrefix(kv, "TRACE") {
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
	tg, _ = New("agent", Config{Type: "exec", Command: []string{os.Args[0]}, DeliveryConfig: DeliveryConfig{Timeout: "200ms"}})
	start := time.Now()
	if err := tg.Deliver(context.Background(), env); err == nil || time.Since(start) > 10*time.Second {
		t.Fatalf("hung command: err = %v after %s", err, time.Since(start))
	}

	tg, _ = New("agent", Config{Type: "exec", Command: []string{os.Args[0], "{{.Args.missing}}"}})
	if err := tg.Deliver(context.Background(), env); err == nil {
		t.Fatal("argv template over a missing arg ran")
	}
}

func TestExecPermanentExitCodes(t *testing.T) {
	for _, tc := range []struct {
		name, script       string
		code               int
		permanent, unwatch bool
	}{
		{"unlisted", "exit 1", 1, false, false},
		{"ssh transport", "exit 255", 255, false, false},
		{"signal", "kill -9 $$", -1, false, false},
		{"permanent", "echo no such user; exit 65", 65, true, false},
		{"gone", "echo no such user; exit 67", 67, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tg, err := New("agent", Config{Type: "exec", Command: []string{"sh", "-c", tc.script}, PermanentExitCodes: []int{65}, UnwatchExitCodes: []int{67}})
			if err != nil {
				t.Fatal(err)
			}
			hop := &Hop{}
			err = tg.Deliver(WithHop(context.Background(), hop), env)
			perm, ok := errors.AsType[*PermanentError](err)
			if err == nil || ok != tc.permanent || ok && perm.Unwatch != tc.unwatch || hop.ExitCode != tc.code {
				t.Fatalf("err = %#v, exit code %d", err, hop.ExitCode)
			}
			if tc.permanent && !strings.Contains(err.Error(), "no such user") {
				t.Fatalf("err = %v, want the command's output", err)
			}
		})
	}
}

func TestWebhookPermanentStatuses(t *testing.T) {
	var status int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(status) }))
	addr := srv.URL
	tg, err := New("bot", Config{Type: "webhook", URL: addr})
	if err != nil {
		t.Fatal(err)
	}
	deliver := func() (failed, permanent bool) {
		err := tg.Deliver(context.Background(), env)
		perm, ok := errors.AsType[*PermanentError](err)
		if ok && perm.Unwatch {
			t.Errorf("status %d unwatches", status)
		}
		return err != nil, ok
	}
	for code, permanent := range map[int]bool{
		400: true, 410: true, 413: true, 414: true, 415: true, 422: true,
		302: false, 401: false, 403: false, 404: false, 405: false, 408: false, 409: false, 425: false, 429: false, 500: false, 502: false, 503: false, 504: false,
	} {
		status = code
		if failed, got := deliver(); !failed || got != permanent {
			t.Errorf("status %d: failed %v, permanent %v, want permanent %v", code, failed, got, permanent)
		}
	}
	srv.Close()
	if failed, permanent := deliver(); !failed || permanent {
		t.Errorf("refused connection: failed %v, permanent %v", failed, permanent)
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
		"bad timeout":    {Type: "exec", Command: []string{"true"}, DeliveryConfig: DeliveryConfig{Timeout: "soon"}},
		"missing secret": {Type: "webhook", URL: "http://x", SecretEnv: "UNSET_SECRET_ENV"},
		"unset url env":  {Type: "webhook", URL: "${UNSET_TARGET_URL}"},
		"unset hdr env":  {Type: "webhook", URL: "http://x", Headers: map[string]string{"Authorization": "Bearer ${UNSET_TARGET_HDR}"}},
		"templated exe":  {Type: "exec", Command: []string{"{{.Args.bin}}", "x"}},
		"field typo":     {Type: "exec", Command: []string{"true", "{{.Summry}}"}},
		"exit code 0":    {Type: "exec", Command: []string{"true"}, PermanentExitCodes: []int{67, 0}},
		"exit code 256":  {Type: "exec", Command: []string{"true"}, PermanentExitCodes: []int{256}},
		"exit code -1":   {Type: "exec", Command: []string{"true"}, UnwatchExitCodes: []int{-1}},
		"webhook exit":   {Type: "webhook", URL: "http://x", PermanentExitCodes: []int{67}},
		"webhook gone":   {Type: "webhook", URL: "http://x", UnwatchExitCodes: []int{67}},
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
	tg, _ := New("agent", Config{Type: "exec", Command: []string{os.Args[0]}, DeliveryConfig: DeliveryConfig{Timeout: "1m"}})
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	err := tg.Deliver(context.Background(), env)
	runtime.ReadMemStats(&after)
	if err == nil || !strings.HasSuffix(err.Error(), "target exploded") || len(err.Error()) > diagnostic.Max || !strings.Contains(err.Error(), diagnostic.Truncated) {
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

func TestExpiredEnvelopeRendersOnExecWithRef(t *testing.T) {
	out := filepath.Join(t.TempDir(), "record.json")
	t.Setenv("HELPER_OUT", out)
	tg, err := New("agent", Config{
		Type:    "exec",
		Command: []string{os.Args[0], "--to={{.Args.to}}", "--ref={{.Ref}}", "--kind={{.Kind}}", "--s={{.State.status}}"},
	})
	if err != nil {
		t.Fatal(err)
	}
	expEnv := Envelope{
		EventID: 7, Subject: "http.json:http://x", WatchID: "w_exp", Ref: "corr-42", Target: "agent",
		Args: map[string]string{"to": "me"}, Summary: "http.json:http://x: watch expired", Count: 1,
		Transition: transition.Transition{Kind: transition.Expired, State: map[string]any{}},
	}
	if err := tg.Deliver(context.Background(), expEnv); err != nil {
		t.Fatalf("deliver expired envelope: %v", err)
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
	if want := []string{"--to=me", "--ref=corr-42", "--kind=expired", "--s="}; !slices.Equal(rec.Argv, want) {
		t.Fatalf("argv = %q, want %q", rec.Argv, want)
	}
	if !slices.Contains(rec.Env, "ROUSE_REF=corr-42") || !slices.Contains(rec.Env, "ROUSE_KIND=expired") {
		t.Fatalf("env = %q", rec.Env)
	}
}

func TestSecretRefParsingAndResolution(t *testing.T) {
	t.Setenv("ROUSE_TEST_SEC", "env-secret-value")
	dir := t.TempDir()
	secFile := filepath.Join(dir, "token.txt")
	if err := os.WriteFile(secFile, []byte("file-secret-value\r\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	emptyFile := filepath.Join(dir, "empty.txt")
	if err := os.WriteFile(emptyFile, []byte("\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	if v, err := resolveSecretRef("env:ROUSE_TEST_SEC"); err != nil || v != "env-secret-value" {
		t.Fatalf("env ref = %q, %v", v, err)
	}
	if v, err := resolveSecretRef("file:" + secFile); err != nil || v != "file-secret-value" {
		t.Fatalf("file ref = %q, %v", v, err)
	}
	linkFile := filepath.Join(dir, "token.link")
	if err := os.Symlink(secFile, linkFile); err != nil {
		t.Fatal(err)
	}
	if v, err := resolveSecretRef("file:" + linkFile); err != nil || v != "file-secret-value" {
		t.Fatalf("symlink file ref = %q, %v", v, err)
	}

	for _, bad := range []string{
		"",
		"raw-secret",
		"env:",
		"env:1BAD",
		"env:UNSET_ROUSE_TEST_SECRET",
		"file:",
		"file:relative/path.txt",
		"file:" + dir,
		"file:" + emptyFile,
		"file:" + filepath.Join(dir, "missing.txt"),
		"vault:foo",
	} {
		if _, err := resolveSecretRef(bad); err == nil {
			t.Errorf("resolveSecretRef(%q) accepted", bad)
		}
	}
}

func TestURLPrefixValidationAndStrictMatching(t *testing.T) {
	if got, err := ValidateURLPrefix("HTTPS://Example.COM:443/api/v1/"); err != nil || got != "https://example.com/api/v1/" {
		t.Fatalf("ValidateURLPrefix normalized = %q, err %v", got, err)
	}
	if got, err := ValidateURLPrefix("http://[::1]:80/hooks"); err != nil || got != "http://[::1]/hooks" {
		t.Fatalf("ValidateURLPrefix ipv6 = %q, err %v", got, err)
	}
	for _, bad := range []string{
		"ftp://example.com/api/",
		"https://user:pass@example.com/api/",
		"https://example.com/api/?a=1",
		"https://example.com/api/#frag",
		"https://example.com/api/../other",
		"https://example.com/api/%2e%2e/other",
		"https://example.com/api/foo%2fbar",
		"https://example.com/api//double",
	} {
		if _, err := ValidateURLPrefix(bad); err == nil {
			t.Errorf("ValidateURLPrefix(%q) accepted", bad)
		}
	}

	goodMatches := [][2]string{
		{"https://api.example.com/v1/items/123", "https://api.example.com/v1/"},
		{"HTTPS://API.EXAMPLE.COM:443/v1/items/123?ok=1", "https://api.example.com/v1/"},
		{"https://api.example.com/v1", "https://api.example.com/v1"},
		{"https://api.example.com/v1/items/123", "https://api.example.com/v1"},
		{"http://127.0.0.1:8080/hooks/a", "http://127.0.0.1:8080/hooks/"},
		{"http://[::1]:8080/hooks/a", "http://[::1]:8080/hooks/"},
		{"https://api.example.com/any/path", "https://api.example.com"},
	}
	for _, pair := range goodMatches {
		if err := MatchURLPrefix(pair[0], pair[1]); err != nil {
			t.Errorf("MatchURLPrefix(%q, %q) failed: %v", pair[0], pair[1], err)
		}
	}

	badMatches := [][2]string{
		{"http://api.example.com/v1/items/1", "https://api.example.com/v1/"},
		{"https://api.example.com:8443/v1/items/1", "https://api.example.com/v1/"},
		{"https://evil.example.com/v1/items/1", "https://api.example.com/v1/"},
		{"https://api.example.com/v1-evil/items/1", "https://api.example.com/v1"},
		{"https://api.example.com/v1", "https://api.example.com/v1/"},
		{"https://api.example.com/v1/../admin", "https://api.example.com/v1/"},
		{"https://api.example.com/v1/%2e%2e/admin", "https://api.example.com/v1/"},
		{"https://api.example.com/v1/items%2f..%2fadmin", "https://api.example.com/v1/"},
		{"https://api.example.com/v1/items%5cadmin", "https://api.example.com/v1/"},
		{"https://api.example.com/v1//items", "https://api.example.com/v1/"},
		{"https://user:pass@api.example.com/v1/items/1", "https://api.example.com/v1/"},
		{"https://api.example.com/v1/items/1#frag", "https://api.example.com/v1/"},
	}
	for _, pair := range badMatches {
		if err := MatchURLPrefix(pair[0], pair[1]); err == nil {
			t.Errorf("MatchURLPrefix(%q, %q) unexpectedly matched", pair[0], pair[1])
		}
	}
}

func TestWebhookTargetURLPrefixCredentialsAndSignatureHeaderCollision(t *testing.T) {
	t.Setenv("OP_BEARER", "op-bearer-tok")
	t.Setenv("OP_HMAC", "op-hmac-sec")

	// Reject both url and url_prefix, neither, or secret + secret_env.
	for name, cfg := range map[string]Config{
		"neither url nor prefix": {Type: "webhook"},
		"both url and prefix":    {Type: "webhook", URL: "https://a.example.com/x", URLPrefix: "https://a.example.com/"},
		"secret and secret_env":  {Type: "webhook", URL: "https://a.example.com/x", Secret: "env:OP_HMAC", SecretEnv: "OP_HMAC"},
		"bearer + auth header":   {Type: "webhook", URL: "https://a.example.com/x", Bearer: "env:OP_BEARER", Headers: map[string]string{"Authorization": "Bearer other"}},
	} {
		if _, err := New("t", cfg); err == nil {
			t.Errorf("%s: accepted invalid webhook target config", name)
		}
	}

	// Reserved signature_header names must be rejected on both target.Config and WebhookSpec.
	for _, hdr := range []string{
		"Idempotency-Key", "X-Rouse-Event", "X-Rouse-Kind", "X-Rouse-Watch-ID", "X-Rouse-Ref",
		"Content-Type", "User-Agent", "Authorization", "Proxy-Authorization", "Cookie",
	} {
		if _, err := New("t", Config{Type: "webhook", URL: "https://a.example.com/x", Secret: "env:OP_HMAC", SignatureHeader: hdr}); err == nil {
			t.Errorf("target.New accepted reserved signature_header %q", hdr)
		}
		sp := WebhookSpec{URL: "https://a.example.com/x", Secret: "env:OP_HMAC", SignatureHeader: hdr}
		if err := NormalizeAndValidateWebhookSpec(&sp, true); err == nil {
			t.Errorf("NormalizeAndValidateWebhookSpec accepted reserved signature_header %q", hdr)
		}
	}
	// Custom non-reserved signature header is allowed.
	if _, err := New("t", Config{Type: "webhook", URL: "https://a.example.com/x", Secret: "env:OP_HMAC", SignatureHeader: "X-Signature-256"}); err != nil {
		t.Fatalf("custom signature_header X-Signature-256 rejected: %v", err)
	}

	// Scoped url_prefix webhook target delivers with operator credentials + watch overrides.
	var gotPath, gotMethod, gotAuth, gotSig, gotWatchHdr, gotTargetHdr string
	var gotBody []byte
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath, gotMethod = r.URL.Path, r.Method
		gotAuth, gotSig = r.Header.Get("Authorization"), r.Header.Get("X-Signature-256")
		gotWatchHdr, gotTargetHdr = r.Header.Get("X-Watch"), r.Header.Get("X-Op")
		gotBody, _ = io.ReadAll(r.Body)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	tg, err := New("api", Config{
		Type:            "webhook",
		URLPrefix:       srv.URL + "/items/",
		Headers:         map[string]string{"X-Op": "from-op"},
		Bearer:          "env:OP_BEARER",
		Secret:          "env:OP_HMAC",
		SignatureHeader: "X-Signature-256",
	})
	if err != nil {
		t.Fatal(err)
	}
	if !tg.IsWebhook() || !tg.HasURLPrefix() {
		t.Fatal("expected webhook target with url_prefix")
	}
	if err := tg.Deliver(context.Background(), env); err == nil {
		t.Fatal("Deliver without per-watch URL succeeded on url_prefix target")
	}

	// Watch cannot set credentials, escape prefix, or override operator headers.
	for name, bad := range map[string]WebhookSpec{
		"missing url":          {Target: "api"},
		"outside prefix":       {Target: "api", URL: srv.URL + "/other/1"},
		"traversal":            {Target: "api", URL: srv.URL + "/items/../admin"},
		"watch bearer":         {Target: "api", URL: srv.URL + "/items/1", Bearer: "env:OP_BEARER"},
		"watch secret":         {Target: "api", URL: srv.URL + "/items/1", Secret: "env:OP_HMAC"},
		"watch sig header":     {Target: "api", URL: srv.URL + "/items/1", SignatureHeader: "X-Sig"},
		"override op header":   {Target: "api", URL: srv.URL + "/items/1", Headers: map[string]string{"X-Op": "evil"}},
		"override auth header": {Target: "api", URL: srv.URL + "/items/1", Headers: map[string]string{"Authorization": "Bearer evil"}},
	} {
		sp := bad
		if err := tg.ValidateWatchWebhook(&sp); err == nil {
			t.Errorf("%s: ValidateWatchWebhook accepted", name)
		}
	}

	// Valid delivery with custom method, non-secret header, and body.
	spec := WebhookSpec{
		Target:  "api",
		URL:     srv.URL + "/items/42/verify",
		Method:  "PATCH",
		Headers: map[string]string{"X-Watch": "ok"},
		Body:    json.RawMessage(`{"verified":true,"delivery_id":"{{delivery_id}}"}`),
	}
	if err := tg.DeliverWithSpec(context.Background(), spec, env); err != nil {
		t.Fatalf("DeliverWithSpec: %v", err)
	}
	mac := hmac.New(sha256.New, []byte("op-hmac-sec"))
	mac.Write(gotBody)
	if gotPath != "/items/42/verify" || gotMethod != "PATCH" || gotAuth != "Bearer op-bearer-tok" ||
		gotSig != "sha256="+hex.EncodeToString(mac.Sum(nil)) || gotWatchHdr != "ok" || gotTargetHdr != "from-op" {
		t.Fatalf("unexpected delivery: path=%q method=%q auth=%q sig=%q watchHdr=%q targetHdr=%q",
			gotPath, gotMethod, gotAuth, gotSig, gotWatchHdr, gotTargetHdr)
	}

	// Fixed-url webhook target allows omitting URL and rejects mismatched URL.
	fixedTg, err := New("fixed", Config{Type: "webhook", URL: srv.URL + "/fixed", Bearer: "env:OP_BEARER"})
	if err != nil {
		t.Fatal(err)
	}
	if err := fixedTg.DeliverWithSpec(context.Background(), WebhookSpec{Target: "fixed"}, env); err != nil {
		t.Fatalf("fixed target omitting URL: %v", err)
	}
	if gotPath != "/fixed" {
		t.Fatalf("fixed target path = %q, want /fixed", gotPath)
	}
	mismatch := WebhookSpec{Target: "fixed", URL: srv.URL + "/other"}
	if err := fixedTg.ValidateWatchWebhook(&mismatch); err == nil {
		t.Fatal("fixed target accepted mismatched URL")
	}
}

func TestRenderWebhookBodyEscapedUnknownAndMixedTypes(t *testing.T) {
	e := Envelope{
		EventID: 9, Subject: "http.json:https://ci.example.com/1", WatchID: "w_9", Ref: "ref-9", Target: "api",
		Summary: "status changed",
		Transition: transition.Transition{
			Kind: transition.Substantive,
			At:   time.Date(2026, 12, 19, 12, 0, 0, 0, time.UTC),
		},
	}
	// Escaped Unicode braces \u007b\u007bref}} must still interpolate, unknown
	// placeholders stay literal, and mixed JSON types remain intact.
	raw := json.RawMessage(`{"escaped":"\u007b\u007bref}}","unknown":"{{nope}}","arr":["{{kind}}",true,null,9007199254740993],"nested":{"id":"{{delivery_id}}"}}`)
	rendered, err := renderWebhookBody(raw, e, "rouse:w_9:9:api")
	if err != nil {
		t.Fatalf("renderWebhookBody: %v", err)
	}
	if !json.Valid(rendered) {
		t.Fatalf("invalid JSON: %s", rendered)
	}
	dec := json.NewDecoder(bytes.NewReader(rendered))
	dec.UseNumber()
	var doc map[string]any
	if err := dec.Decode(&doc); err != nil {
		t.Fatal(err)
	}
	if doc["escaped"] != "ref-9" || doc["unknown"] != "{{nope}}" {
		t.Fatalf("doc = %#v", doc)
	}
	arr := doc["arr"].([]any)
	if arr[0] != "substantive" || arr[1] != true || arr[2] != nil || fmt.Sprint(arr[3]) != "9007199254740993" {
		t.Fatalf("arr = %#v", arr)
	}
	if doc["nested"].(map[string]any)["id"] != "rouse:w_9:9:api" {
		t.Fatalf("nested = %#v", doc["nested"])
	}

	// Also verify escaped placeholder in ExpireBody via DeliverWebhook.
	var gotBody []byte
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotBody, _ = io.ReadAll(r.Body)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()
	expEnv := e
	expEnv.Kind = transition.Expired
	if err := DeliverWebhook(context.Background(), WebhookSpec{
		URL:        srv.URL,
		ExpireBody: json.RawMessage(`{"outcome":"expired","ref":"\u007b\u007bref}}","kind":"\u007b\u007bkind}}"}`),
	}, expEnv); err != nil {
		t.Fatal(err)
	}
	var expDoc map[string]any
	if err := json.Unmarshal(gotBody, &expDoc); err != nil || expDoc["ref"] != "ref-9" || expDoc["kind"] != "expired" {
		t.Fatalf("escaped expire_body = %s (%v)", gotBody, err)
	}
}

func TestNormalizeAndValidateWebhookSpec(t *testing.T) {
	t.Setenv("WB_TOK", "tok-123")
	t.Setenv("WB_HMAC", "hmac-123")

	good := WebhookSpec{
		URL:        "https://cb.example.com/items/1",
		Method:     "patch",
		Headers:    map[string]string{"X-Source": "ci"},
		Bearer:     "env:WB_TOK",
		Secret:     "env:WB_HMAC",
		Body:       json.RawMessage(` { "ok" : true } `),
		ExpireBody: json.RawMessage(` { "ok" : false } `),
	}
	if err := NormalizeAndValidateWebhookSpec(&good, true); err != nil {
		t.Fatalf("valid spec rejected: %v", err)
	}
	if good.Method != http.MethodPatch {
		t.Fatalf("method = %q, want PATCH", good.Method)
	}
	if string(good.Body) != `{"ok":true}` || string(good.ExpireBody) != `{"ok":false}` {
		t.Fatalf("compacted bodies = %s / %s", good.Body, good.ExpireBody)
	}

	badCases := map[string]WebhookSpec{
		"non-http url":        {URL: "ftp://example.com/cb"},
		"embedded creds":      {URL: "https://user:pass@example.com/cb"},
		"bad method":          {URL: "https://example.com/cb", Method: "DELETE"},
		"raw authorization":   {URL: "https://example.com/cb", Headers: map[string]string{"Authorization": "Bearer raw"}},
		"raw cookie":          {URL: "https://example.com/cb", Headers: map[string]string{"Cookie": "sid=abc"}},
		"reserved header":     {URL: "https://example.com/cb", Headers: map[string]string{"Idempotency-Key": "custom"}},
		"bearer conflict":     {URL: "https://example.com/cb", Bearer: "env:WB_TOK", SecretHeaders: map[string]string{"Authorization": "env:WB_TOK"}},
		"sig without secret":  {URL: "https://example.com/cb", SignatureHeader: "X-Sig"},
		"unset bearer env":    {URL: "https://example.com/cb", Bearer: "env:NO_SUCH_WB_VAR"},
		"invalid body json":   {URL: "https://example.com/cb", Body: json.RawMessage(`{not-json`)},
		"invalid expire json": {URL: "https://example.com/cb", ExpireBody: json.RawMessage(`nope`)},
	}
	for name, spec := range badCases {
		s := spec
		if err := NormalizeAndValidateWebhookSpec(&s, true); err == nil {
			t.Errorf("%s: accepted invalid webhook spec", name)
		}
	}
}

func TestDeliverWebhookBearerOnlyOptionalHMACCustomBodiesAndRedaction(t *testing.T) {
	t.Setenv("CB_BEARER", "super-bearer-secret")
	t.Setenv("CB_HMAC", "super-hmac-secret")
	keyFile := filepath.Join(t.TempDir(), "api.key")
	if err := os.WriteFile(keyFile, []byte("file-api-key-999\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	var gotMethod, gotAuth, gotAPIKey, gotSig, gotIdem, gotKind, gotWatch, gotRef string
	var gotBody []byte
	status := http.StatusOK
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotMethod = r.Method
		gotAuth = r.Header.Get("Authorization")
		gotAPIKey = r.Header.Get("X-API-Key")
		gotSig = r.Header.Get("X-Rouse-Signature")
		gotIdem = r.Header.Get("Idempotency-Key")
		gotKind = r.Header.Get("X-Rouse-Kind")
		gotWatch = r.Header.Get("X-Rouse-Watch-ID")
		gotRef = r.Header.Get("X-Rouse-Ref")
		gotBody, _ = io.ReadAll(r.Body)
		w.WriteHeader(status)
		if status >= 400 {
			w.Write([]byte("denied " + gotAuth + " " + gotAPIKey + " " + r.URL.RawQuery))
		}
	}))
	defer srv.Close()

	baseEnv := Envelope{
		EventID: 15, Subject: "http.json:https://ci.example.com/build/1", WatchID: "w_abc", Ref: "item-123", Target: InlineWebhookName,
		Summary: `http.json:https://ci.example.com/build/1: status "pending" -> "passed"`,
		Count:   1,
		Transition: transition.Transition{
			Kind:  transition.Substantive,
			State: map[string]any{"status": "passed"},
			At:    time.Date(2026, 12, 19, 10, 0, 0, 0, time.UTC),
		},
	}

	// 1. Bearer-only auth (no HMAC signing) with default canonical envelope.
	specBearerOnly := WebhookSpec{
		URL:           srv.URL + "/cb",
		Bearer:        "env:CB_BEARER",
		SecretHeaders: map[string]string{"X-API-Key": "file:" + keyFile},
	}
	if err := DeliverWebhook(context.Background(), specBearerOnly, baseEnv); err != nil {
		t.Fatalf("bearer-only deliver: %v", err)
	}
	wantIdem := "rouse:w_abc:15:@webhook"
	if gotMethod != http.MethodPost || gotAuth != "Bearer super-bearer-secret" || gotAPIKey != "file-api-key-999" ||
		gotSig != "" || gotIdem != wantIdem || gotKind != "substantive" || gotWatch != "w_abc" || gotRef != "item-123" {
		t.Fatalf("unexpected headers: method=%q auth=%q apikey=%q sig=%q idem=%q kind=%q watch=%q ref=%q",
			gotMethod, gotAuth, gotAPIKey, gotSig, gotIdem, gotKind, gotWatch, gotRef)
	}
	var decoded Envelope
	if err := json.Unmarshal(gotBody, &decoded); err != nil || decoded.Ref != "item-123" || decoded.EventID != 15 {
		t.Fatalf("default body = %s, err=%v", gotBody, err)
	}

	// 2. Custom body + expire body with JSON-safe metadata interpolation + optional HMAC + PUT.
	specCustom := WebhookSpec{
		URL:        srv.URL + "/cb?token=query-secret",
		Method:     http.MethodPut,
		Bearer:     "env:CB_BEARER",
		Secret:     "env:CB_HMAC",
		Body:       json.RawMessage(`{"outcome":"matched","delivery_id":"{{delivery_id}}","ref":"{{ref}}","kind":"{{kind}}","summary":"{{summary}}","big":9007199254740993}`),
		ExpireBody: json.RawMessage(`{"outcome":"expired","delivery_id":"{{delivery_id}}","ref":"{{ref}}","kind":"{{kind}}","watch_id":"{{watch_id}}","at":"{{at}}"}`),
	}
	if err := DeliverWebhook(context.Background(), specCustom, baseEnv); err != nil {
		t.Fatalf("custom body deliver: %v", err)
	}
	if gotMethod != http.MethodPut {
		t.Fatalf("method = %q, want PUT", gotMethod)
	}
	mac := hmac.New(sha256.New, []byte("super-hmac-secret"))
	mac.Write(gotBody)
	if wantSig := "sha256=" + hex.EncodeToString(mac.Sum(nil)); gotSig != wantSig {
		t.Fatalf("sig = %q, want %q over rendered body %s", gotSig, wantSig, gotBody)
	}
	if !json.Valid(gotBody) {
		t.Fatalf("rendered body is not valid JSON: %s", gotBody)
	}
	dec := json.NewDecoder(bytes.NewReader(gotBody))
	dec.UseNumber()
	var m map[string]any
	if err := dec.Decode(&m); err != nil {
		t.Fatalf("decode rendered body: %v", err)
	}
	if m["outcome"] != "matched" || m["delivery_id"] != wantIdem || m["ref"] != "item-123" || m["kind"] != "substantive" ||
		m["summary"] != baseEnv.Summary || fmt.Sprint(m["big"]) != "9007199254740993" {
		t.Fatalf("rendered normal body = %#v", m)
	}

	// Expired transition selects ExpireBody.
	expEnv := baseEnv
	expEnv.EventID = 16
	expEnv.Kind = transition.Expired
	expEnv.Summary = "http.json:https://ci.example.com/build/1: watch expired"
	if err := DeliverWebhook(context.Background(), specCustom, expEnv); err != nil {
		t.Fatalf("expire body deliver: %v", err)
	}
	var expMap map[string]any
	if err := json.Unmarshal(gotBody, &expMap); err != nil {
		t.Fatalf("decode expire body: %v (%s)", err, gotBody)
	}
	wantExpIdem := "rouse:w_abc:16:@webhook"
	if expMap["outcome"] != "expired" || expMap["delivery_id"] != wantExpIdem || expMap["kind"] != "expired" ||
		expMap["watch_id"] != "w_abc" || expMap["at"] != "2026-12-19T10:00:00Z" || gotIdem != wantExpIdem {
		t.Fatalf("rendered expire body = %#v (idem=%q)", expMap, gotIdem)
	}

	// 3. Error redacts bearer, secret header, HMAC secret, and URL query secret.
	status = http.StatusUnauthorized
	err := DeliverWebhook(context.Background(), WebhookSpec{
		URL:           srv.URL + "/cb?token=query-secret",
		Bearer:        "env:CB_BEARER",
		SecretHeaders: map[string]string{"X-API-Key": "file:" + keyFile},
		Secret:        "env:CB_HMAC",
	}, baseEnv)
	if err == nil {
		t.Fatal("401 counted as delivered")
	}
	for _, secret := range []string{"super-bearer-secret", "file-api-key-999", "super-hmac-secret", "query-secret"} {
		if strings.Contains(err.Error(), secret) {
			t.Errorf("error %q leaked secret %q", err, secret)
		}
	}
}
