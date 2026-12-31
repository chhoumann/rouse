package daemon

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/chhoumann/rouse/internal/api"
	"github.com/chhoumann/rouse/internal/store"
	"github.com/chhoumann/rouse/internal/target"
)

// The inline_webhooks policy reaches the outbox: with it, a callback that is
// refused dies after its one attempt instead of being retried.
func TestInlineWebhookPolicyFromConfig(t *testing.T) {
	t.Parallel()
	var value, calls atomic.Int64
	src := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			calls.Add(1)
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		fmt.Fprintf(w, `{"v":%d}`, value.Load())
	}))
	defer src.Close()
	h := start(t, fmt.Sprintf("inline_webhooks: {allowed_url_prefixes: [%s], max_attempts: 1, timeout: 5s, concurrency: 2}\n", src.URL))
	w := h.watch(api.WatchSpec{Kind: "http.json", Ref: src.URL + "/x", Fields: map[string]string{"v": "v"}, Interval: "20ms", Webhook: &target.WebhookSpec{URL: src.URL + "/cb"}})
	h.polled(w.ID)
	value.Store(1)
	eventually(t, "the callback to die", func() bool {
		dead, _, _ := h.client.OutboxPage(t.Context(), store.Dead, api.Page{})
		return len(dead) == 1 && dead[0].Attempts == 1 && calls.Load() == 1
	})
}

func TestInlineWebhookPolicyIsValidated(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "rouse.yaml")
	if err := os.WriteFile(path, []byte("inline_webhooks: {timeout: soon}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := LoadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	cfg.DB = filepath.Join(t.TempDir(), "rouse.db")
	if d, err := New(cfg, quiet()); err == nil || !strings.Contains(err.Error(), "inline_webhooks: timeout") {
		if d != nil {
			d.Close()
		}
		t.Fatalf("err = %v, want one naming inline_webhooks: timeout", err)
	}
}
