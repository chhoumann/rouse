package target

import (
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
	"strings"
	"testing"
	"time"

	"github.com/chhoumann/rouse/internal/transition"
)

var env = Envelope{
	EventID: 42, Subject: "acme/app#7", WatchID: "w_1", Target: "agent",
	Args: map[string]string{"session": "s-1; rm -rf /", "pane-id": "p2"}, Summary: "acme/app#7: state open -> merged", Count: 1,
	Transition: transition.Transition{Kind: transition.Substantive, State: map[string]any{"state": "merged"}},
}

// TestMain lets the test binary act as the exec target's command: it records
// argv, stdin and ROUSE_* env to $HELPER_OUT.
func TestMain(m *testing.M) {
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
	// The shell metacharacters arrive as one literal argument: no shell ran.
	want := []string{"--to", "s-1; rm -rf /", "acme/app#7: state open -> merged"}
	if strings.Join(rec.Argv, "|") != strings.Join(want, "|") {
		t.Fatalf("argv = %q, want %q", rec.Argv, want)
	}
	var got Envelope
	if err := json.Unmarshal([]byte(rec.Stdin), &got); err != nil || got.EventID != 42 || got.State["state"] != "merged" {
		t.Fatalf("stdin = %s", rec.Stdin)
	}
	for _, kv := range []string{"ROUSE_EVENT_ID=42", "ROUSE_SUBJECT=acme/app#7", "ROUSE_KIND=substantive", "ROUSE_ARG_PANE_ID=p2"} {
		if !strings.Contains(strings.Join(rec.Env, "\n"), kv) {
			t.Errorf("env lacks %s: %v", kv, rec.Env)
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
	} {
		if _, err := New("x", cfg); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}
