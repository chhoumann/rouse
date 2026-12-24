package target

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/chhoumann/rouse/internal/trace"
)

var span = trace.Context{TraceID: "4bf92f3577b34da6a3ce929d0e0e4736", SpanID: "00f067aa0ba902b7", Flags: "01"}

const spanHeader = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"

func tracedEnv(status *int) Envelope {
	e := env
	e.Trace, e.HTTPStatus = span, status
	return e
}

// Rouse's own traceparent replaces any that the target or watch configures, on
// every way to reach a webhook.
func TestWebhookSendsTheDeliverysTraceparent(t *testing.T) {
	var got http.Header
	var body []byte
	code := http.StatusAccepted
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = r.Header
		body, _ = io.ReadAll(r.Body)
		w.WriteHeader(code)
	}))
	defer srv.Close()
	t.Setenv("STALE", "stale")
	plain, err := New("bot", Config{Type: "webhook", URL: srv.URL, Headers: map[string]string{"traceparent": "stale", "X-Tenant": "a"}})
	if err != nil {
		t.Fatal(err)
	}
	secret, err := New("bot", Config{Type: "webhook", URL: srv.URL, SecretHeaders: map[string]string{"TraceParent": "env:STALE"}, Headers: map[string]string{"X-Tenant": "a"}})
	if err != nil {
		t.Fatal(err)
	}
	open, err := New("bot", Config{Type: "webhook", URL: srv.URL, Headers: map[string]string{"X-Tenant": "a"}})
	if err != nil {
		t.Fatal(err)
	}
	watch := map[string]string{"TRACEPARENT": "stale"}
	for name, deliver := range map[string]func(Envelope) error{
		"target header": func(e Envelope) error { return plain.Deliver(context.Background(), e) },
		"secret header": func(e Envelope) error { return secret.Deliver(context.Background(), e) },
		"watch header": func(e Envelope) error {
			return open.DeliverWithSpec(context.Background(), WebhookSpec{Target: "bot", Headers: watch}, e)
		},
		"inline header": func(e Envelope) error {
			return DeliverWebhook(context.Background(), WebhookSpec{URL: srv.URL, Headers: map[string]string{"traceparent": "stale", "X-Tenant": "a"}}, e)
		},
	} {
		t.Run(name, func(t *testing.T) {
			for _, code = range []int{http.StatusAccepted, http.StatusServiceUnavailable} {
				status := 0
				err := deliver(tracedEnv(&status))
				if (err == nil) != (code == http.StatusAccepted) || status != code {
					t.Fatalf("answer %d: status %d, err %v", code, status, err)
				}
				if tp := got.Values("traceparent"); !slices.Equal(tp, []string{spanHeader}) || got.Get("X-Tenant") != "a" {
					t.Fatalf("headers = %v, want only %s and the tenant", got, spanHeader)
				}
			}
			var payload map[string]any
			if err := json.Unmarshal(body, &payload); err != nil {
				t.Fatal(err)
			}
			for key := range payload {
				if k := strings.ToLower(key); strings.Contains(k, "trace") || strings.Contains(k, "status") {
					t.Fatalf("the envelope grew a %q field: %s", key, body)
				}
			}
		})
	}
}

func TestNoAnswerLeavesNoHTTPStatus(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body)
		<-r.Context().Done()
	}))
	defer srv.Close()
	tg, err := New("bot", Config{Type: "webhook", URL: srv.URL, Timeout: "50ms"})
	if err != nil {
		t.Fatal(err)
	}
	status := 0
	if err := tg.Deliver(context.Background(), tracedEnv(&status)); err == nil || status != 0 {
		t.Fatalf("timed out delivery: status %d, err %v", status, err)
	}
}

func TestSignatureHeaderCannotBeTraceparent(t *testing.T) {
	t.Setenv("KEY", "k")
	if _, err := New("bot", Config{Type: "webhook", URL: "https://x.example", Secret: "env:KEY", SignatureHeader: "traceparent"}); err == nil {
		t.Fatal("signature_header traceparent was accepted")
	}
}

// The command sees one TRACEPARENT, the delivery's, and no state of whatever
// trace the daemon was started in.
func TestExecSetsTraceparent(t *testing.T) {
	out := filepath.Join(t.TempDir(), "record.json")
	t.Setenv("HELPER_OUT", out)
	t.Setenv("TRACEPARENT", "00-11111111111111111111111111111111-2222222222222222-00")
	t.Setenv("TRACESTATE", "vendor=1")
	tg, err := New("agent", Config{Type: "exec", Command: []string{os.Args[0]}})
	if err != nil {
		t.Fatal(err)
	}
	status := 0
	if err := tg.Deliver(context.Background(), tracedEnv(&status)); err != nil {
		t.Fatal(err)
	}
	var rec struct{ Env []string }
	data, _ := os.ReadFile(out)
	if err := json.Unmarshal(data, &rec); err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, kv := range rec.Env {
		if strings.HasPrefix(kv, "TRACE") {
			got = append(got, kv)
		}
	}
	if !slices.Equal(got, []string{"TRACEPARENT=" + spanHeader}) || status != 0 {
		t.Fatalf("env = %q, status %d", got, status)
	}
}
