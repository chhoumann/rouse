package daemon

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/chhoumann/rouse/internal/api"
	"github.com/chhoumann/rouse/internal/store"
	"github.com/chhoumann/rouse/internal/target"
	"github.com/chhoumann/rouse/internal/transition"
)

func TestWatchTTLValidationExpiryZeroPollingAndExpireCallback(t *testing.T) {
	t.Setenv("EXP_BEARER", "exp-bearer-tok")

	var polls atomic.Int32
	src := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		polls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, `{"status":"pending"}`)
	}))
	defer src.Close()

	var cbMu sync.Mutex
	var cbPayloads []map[string]any
	var cbHeaders []http.Header
	cb := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		var doc map[string]any
		if err := json.Unmarshal(body, &doc); err != nil {
			t.Errorf("callback non-json body: %s", body)
		}
		cbMu.Lock()
		cbPayloads = append(cbPayloads, doc)
		cbHeaders = append(cbHeaders, r.Header.Clone())
		cbMu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer cb.Close()

	rec := newWakeRecorder(t)
	h := start(t, fmt.Sprintf(`
targets:
  bot: {type: webhook, url: %s}
  cb_sink:
    type: webhook
    url_prefix: %s/hooks/
    bearer: env:EXP_BEARER
`, rec.srv.URL, cb.URL))

	ctx := context.Background()

	// Validation: mutually exclusive, non-positive TTL, invalid/past expires_at.
	badSpecs := []struct {
		name string
		spec api.WatchSpec
	}{
		{
			name: "both ttl and expires_at",
			spec: api.WatchSpec{Kind: "http.json", Ref: src.URL, Fields: map[string]string{"status": "status"}, Target: "bot", TTL: "10s", ExpiresAt: time.Now().UTC().Add(time.Minute).Format(time.RFC3339)},
		},
		{
			name: "zero ttl",
			spec: api.WatchSpec{Kind: "http.json", Ref: src.URL, Fields: map[string]string{"status": "status"}, Target: "bot", TTL: "0s"},
		},
		{
			name: "negative ttl",
			spec: api.WatchSpec{Kind: "http.json", Ref: src.URL, Fields: map[string]string{"status": "status"}, Target: "bot", TTL: "-5s"},
		},
		{
			name: "bad ttl",
			spec: api.WatchSpec{Kind: "http.json", Ref: src.URL, Fields: map[string]string{"status": "status"}, Target: "bot", TTL: "soon"},
		},
		{
			name: "invalid expires_at",
			spec: api.WatchSpec{Kind: "http.json", Ref: src.URL, Fields: map[string]string{"status": "status"}, Target: "bot", ExpiresAt: "tomorrow"},
		},
		{
			name: "past expires_at",
			spec: api.WatchSpec{Kind: "http.json", Ref: src.URL, Fields: map[string]string{"status": "status"}, Target: "bot", ExpiresAt: time.Now().UTC().Add(-time.Second).Format(time.RFC3339)},
		},
	}
	for _, tc := range badSpecs {
		_, err := h.client.AddWatch(ctx, tc.spec, api.AddWatchOptions{NoVerify: true})
		var apiErr *api.APIError
		if !errors.As(err, &apiErr) || apiErr.Code != http.StatusBadRequest {
			t.Errorf("%s: err = %v, want 400 Bad Request", tc.name, err)
		}
	}

	// Register watch with interval (1h) MUCH longer than ttl (150ms) combining
	// --target bot and --webhook-target cb_sink.
	w, err := h.client.AddWatch(ctx, api.WatchSpec{
		Kind:        "http.json",
		Ref:         src.URL,
		ExternalRef: "ttl-case-1",
		Target:      "bot",
		Webhook: &target.WebhookSpec{
			Target:     "cb_sink",
			URL:        cb.URL + "/hooks/expire",
			Body:       json.RawMessage(`{"outcome":"matched","delivery_id":"{{delivery_id}}"}`),
			ExpireBody: json.RawMessage(`{"outcome":"expired","delivery_id":"{{delivery_id}}","ref":"{{ref}}","kind":"{{kind}}"}`),
		},
		Fields:   map[string]string{"status": "status"},
		Interval: "1h",
		TTL:      "150ms",
	}, api.AddWatchOptions{})
	if err != nil {
		t.Fatalf("AddWatch with ttl: %v", err)
	}
	if w.ExpiresAt.IsZero() || w.Ref != "ttl-case-1" {
		t.Fatalf("registered watch = %+v, want non-zero ExpiresAt and Ref", w)
	}

	eventually(t, "watch expired", func() bool {
		got, err := h.client.Watch(ctx, w.ID)
		return err == nil && got.Status == store.Expired
	})
	eventually(t, "bot received expired wake", func() bool { return len(rec.got()) == 1 })
	eventually(t, "cb_sink received expire body", func() bool {
		cbMu.Lock()
		defer cbMu.Unlock()
		return len(cbPayloads) == 1
	})

	if got := rec.got()[0]; got.Kind != transition.Expired || got.Ref != "ttl-case-1" || got.State["status"] != "pending" {
		t.Fatalf("bot expired envelope = %+v", got)
	}
	cbMu.Lock()
	payload := cbPayloads[0]
	hdr := cbHeaders[0]
	cbMu.Unlock()
	if payload["outcome"] != "expired" || payload["ref"] != "ttl-case-1" || payload["kind"] != "expired" {
		t.Fatalf("cb_sink expire payload = %#v", payload)
	}
	if hdr.Get("Authorization") != "Bearer exp-bearer-tok" || hdr.Get("Idempotency-Key") == "" || payload["delivery_id"] != hdr.Get("Idempotency-Key") {
		t.Fatalf("cb_sink expire headers = %v payload = %#v", hdr, payload)
	}

	// Zero leaked polls happen after expiry.
	pollsAtExpiry := polls.Load()
	time.Sleep(150 * time.Millisecond)
	if after := polls.Load(); after != pollsAtExpiry {
		t.Fatalf("polled %d times after expiry (at=%d after=%d)", after-pollsAtExpiry, pollsAtExpiry, after)
	}

	st, err := h.client.Status(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if st.Watches[store.Expired] != 1 {
		t.Fatalf("status watches = %+v, want 1 expired", st.Watches)
	}
}

func TestAPIvsConfigWebhookCredentialAndDestinationPolicy(t *testing.T) {
	const (
		rawBearer = "raw-bearer-secret-xyz-987"
		rawHMAC   = "raw-hmac-secret-uvw-654"
		rawFile   = "raw-file-header-secret-321"
		rawQuery  = "raw-query-param-secret-111"
	)
	t.Setenv("OP_BEARER_ENV", rawBearer)
	t.Setenv("OP_HMAC_ENV", rawHMAC)
	secFile := filepath.Join(t.TempDir(), "header.secret")
	if err := os.WriteFile(secFile, []byte(rawFile+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	var srcMu sync.Mutex
	statusVal := "running"
	src := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		srcMu.Lock()
		v := statusVal
		srcMu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprintf(w, `{"status":%q}`, v)
	}))
	defer src.Close()

	type delivery struct {
		path   string
		method string
		auth   string
		apiKey string
		sig    string
		idem   string
		kind   string
		ref    string
		body   []byte
	}
	var cbMu sync.Mutex
	var deliveries []delivery
	failFirstTwo := 2
	cb := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		cbMu.Lock()
		deliveries = append(deliveries, delivery{
			path:   r.URL.Path,
			method: r.Method,
			auth:   r.Header.Get("Authorization"),
			apiKey: r.Header.Get("X-Secret-Key"),
			sig:    r.Header.Get("X-Rouse-Signature"),
			idem:   r.Header.Get("Idempotency-Key"),
			kind:   r.Header.Get("X-Rouse-Kind"),
			ref:    r.Header.Get("X-Rouse-Ref"),
			body:   body,
		})
		shouldFail := strings.HasPrefix(r.URL.Path, "/api/items/") && failFirstTwo > 0
		if shouldFail {
			failFirstTwo--
		}
		cbMu.Unlock()
		if shouldFail {
			w.WriteHeader(http.StatusServiceUnavailable)
			fmt.Fprintf(w, "boom %s %s %s", r.Header.Get("Authorization"), r.Header.Get("X-Secret-Key"), r.URL.RawQuery)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer cb.Close()

	// Target named "@webhook" is reserved, while another "@ops" name is allowed.
	if _, err := New(Config{
		DB:      filepath.Join(t.TempDir(), "r.db"),
		Targets: map[string]target.Config{"@webhook": {Type: "exec", Command: []string{"true"}}},
	}, quiet()); err == nil {
		t.Fatal("daemon accepted reserved target name @webhook")
	}

	// 1. Fail-closed default: daemon without inline_webhooks.allowed_url_prefixes
	// rejects standalone API inline webhooks AND any API credential refs with 403.
	dir := t.TempDir()
	var logBuf syncBuffer
	opts := Options{
		Version:     "test",
		Log:         slog.New(slog.NewTextHandler(&logBuf, nil)),
		Spans:       io.Discard,
		BackoffBase: 20 * time.Millisecond,
		BackoffMax:  50 * time.Millisecond,
	}
	cfgYAML := fmt.Sprintf(`
targets:
  "@ops":
    type: exec
    command: ["true"]
  api_sink:
    type: webhook
    url_prefix: %s/api/items/
    bearer: env:OP_BEARER_ENV
    secret_headers:
      X-Secret-Key: file:%s
    secret: env:OP_HMAC_ENV
watches:
  - id: cfg-inline
    kind: http.json
    ref: %s/cfg
    fields: {status: status}
    interval: 30ms
    external_ref: cfg-ref-1
    policy:
      emit_initial: true
      auto_complete: {status: {in: [done]}}
    webhook:
      url: %s/cfg-cb
      bearer: env:OP_BEARER_ENV
`, cb.URL, secFile, src.URL, cb.URL)

	h := startIn(t, dir, cfgYAML, opts)
	ctx := context.Background()

	// API must reject credential refs (bearer, secret, secret_headers) with 403.
	for name, wb := range map[string]*target.WebhookSpec{
		"api bearer":        {URL: cb.URL + "/api/items/1", Bearer: "env:OP_BEARER_ENV"},
		"api secret":        {URL: cb.URL + "/api/items/1", Secret: "env:OP_HMAC_ENV"},
		"api secret_header": {URL: cb.URL + "/api/items/1", SecretHeaders: map[string]string{"X-Key": "file:" + secFile}},
		"api target+bearer": {Target: "api_sink", URL: cb.URL + "/api/items/1", Bearer: "env:OP_BEARER_ENV"},
		"api inline closed": {URL: cb.URL + "/unapproved"},
	} {
		_, err := h.client.AddWatch(ctx, api.WatchSpec{
			Kind: "http.json", Ref: src.URL, Fields: map[string]string{"status": "status"}, Webhook: wb,
		}, api.AddWatchOptions{NoVerify: true})
		var apiErr *api.APIError
		if !errors.As(err, &apiErr) || apiErr.Code != http.StatusForbidden {
			t.Errorf("%s: err = %v, want 403 Forbidden", name, err)
		}
	}

	// API watch referencing api_sink outside url_prefix or with traversal is rejected.
	for name, badURL := range map[string]string{
		"outside prefix": cb.URL + "/api/other/1",
		"traversal":      cb.URL + "/api/items/../admin",
		"encoded slash":  cb.URL + "/api/items/1%2f..%2fadmin",
	} {
		_, err := h.client.AddWatch(ctx, api.WatchSpec{
			Kind: "http.json", Ref: src.URL, Fields: map[string]string{"status": "status"},
			Webhook: &target.WebhookSpec{Target: "api_sink", URL: badURL},
		}, api.AddWatchOptions{NoVerify: true})
		var apiErr *api.APIError
		if !errors.As(err, &apiErr) || apiErr.Code != http.StatusBadRequest {
			t.Errorf("%s: err = %v, want 400 Bad Request", name, err)
		}
	}

	// Config watch with inline webhook + secret refs delivers cleanly!
	eventually(t, "config inline webhook delivered", func() bool {
		cbMu.Lock()
		defer cbMu.Unlock()
		for _, d := range deliveries {
			if d.path == "/cfg-cb" && d.auth == "Bearer "+rawBearer && d.ref == "cfg-ref-1" {
				return true
			}
		}
		return false
	})

	// API watch bound to operator url_prefix target delivers with operator creds,
	// retries on 503 with deterministic Idempotency-Key + body delivery_id, and
	// NEVER writes raw secrets into SQLite or daemon logs.
	w, err := h.client.AddWatch(ctx, api.WatchSpec{
		Kind:        "http.json",
		Ref:         src.URL,
		ExternalRef: "verify-42",
		Webhook: &target.WebhookSpec{
			Target:  "api_sink",
			URL:     cb.URL + "/api/items/42/verify?key=" + rawQuery,
			Method:  http.MethodPatch,
			Headers: map[string]string{"X-Caller": "rouse-e2e"},
			Body:    json.RawMessage(`{"verified":true,"delivery_id":"{{delivery_id}}","ref":"{{ref}}","watch_id":"{{watch_id}}","kind":"{{kind}}"}`),
		},
		Fields:   map[string]string{"status": "status"},
		Interval: "30ms",
		Policy:   api.PolicySpec{AutoComplete: transition.Match{"status": {In: []string{"done"}}}},
	}, api.AddWatchOptions{})
	if err != nil {
		t.Fatalf("AddWatch with webhook.target api_sink: %v", err)
	}
	if strings.Contains(w.Spec.Webhook.URL, rawQuery) || !strings.Contains(w.Spec.Webhook.URL, "?key=[redacted]") {
		t.Fatalf("API watch webhook URL not redacted: %q", w.Spec.Webhook.URL)
	}

	srcMu.Lock()
	statusVal = "done"
	srcMu.Unlock()

	eventually(t, "api_sink delivered after 5xx retries", func() bool {
		rows, _, err := h.client.OutboxPage(ctx, store.Delivered, api.Page{Limit: 10})
		if err != nil {
			return false
		}
		for _, r := range rows {
			if r.Target == "api_sink" {
				return true
			}
		}
		return false
	})

	cbMu.Lock()
	var itemDeliveries []delivery
	for _, d := range deliveries {
		if d.path == "/api/items/42/verify" {
			itemDeliveries = append(itemDeliveries, d)
		}
	}
	cbMu.Unlock()
	if len(itemDeliveries) != 3 {
		t.Fatalf("got %d attempts for api_sink, want 3 (2 failures + 1 success)", len(itemDeliveries))
	}
	for i, d := range itemDeliveries {
		if d.method != http.MethodPatch || d.auth != "Bearer "+rawBearer || d.apiKey != rawFile ||
			d.idem == "" || d.idem != itemDeliveries[0].idem || d.kind != "substantive" || d.ref != "verify-42" {
			t.Errorf("attempt %d unexpected: %+v", i, d)
		}
		mac := hmac.New(sha256.New, []byte(rawHMAC))
		mac.Write(d.body)
		if wantSig := "sha256=" + hex.EncodeToString(mac.Sum(nil)); d.sig != wantSig {
			t.Errorf("attempt %d sig = %q, want %q", i, d.sig, wantSig)
		}
		var bodyMap map[string]any
		if err := json.Unmarshal(d.body, &bodyMap); err != nil {
			t.Fatalf("attempt %d invalid JSON: %v", i, err)
		}
		if bodyMap["delivery_id"] != d.idem || bodyMap["ref"] != "verify-42" || bodyMap["watch_id"] != w.ID || bodyMap["verified"] != true {
			t.Errorf("attempt %d body = %#v", i, bodyMap)
		}
	}

	// SECURITY INVARIANT: raw secrets MUST NEVER appear anywhere in SQLite rows or daemon logs!
	db, err := sql.Open("sqlite", filepath.Join(dir, "rouse.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var dump bytes.Buffer
	for _, query := range []string{
		`SELECT id, subject, ref, spec, last_error FROM watches`,
		`SELECT id, subject, watch_id, watch_ref, summary, transition FROM events`,
		`SELECT id, target, args, webhook, last_error FROM outbox`,
		`SELECT stream, subject, state, cursor FROM snapshots`,
	} {
		rows, err := db.Query(query)
		if err != nil {
			t.Fatalf("query %q: %v", query, err)
		}
		cols, _ := rows.Columns()
		vals := make([]any, len(cols))
		ptrs := make([]any, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		for rows.Next() {
			if err := rows.Scan(ptrs...); err != nil {
				rows.Close()
				t.Fatal(err)
			}
			for _, v := range vals {
				fmt.Fprintf(&dump, "%v ", v)
			}
			dump.WriteByte('\n')
		}
		rows.Close()
	}
	dbText := dump.String()
	logText := logBuf.String()
	for _, secret := range []string{rawBearer, rawHMAC, rawFile} {
		if strings.Contains(dbText, secret) {
			t.Fatalf("SECURITY VIOLATION: raw secret %q found in SQLite database", secret)
		}
		if strings.Contains(logText, secret) {
			t.Fatalf("SECURITY VIOLATION: raw secret %q found in daemon logs", secret)
		}
	}
	if strings.Contains(logText, rawQuery) {
		t.Fatalf("SECURITY VIOLATION: URL query secret %q found in daemon logs", rawQuery)
	}

	// 2. Explicit inline_webhooks.allowed_url_prefixes allows unauthenticated inline
	// API callbacks strictly under allowed prefixes and rejects everything else.
	h2 := start(t, fmt.Sprintf(`
inline_webhooks:
  allowed_url_prefixes:
    - %s/public/
`, cb.URL))
	if _, err := h2.client.AddWatch(ctx, api.WatchSpec{
		Kind: "http.json", Ref: src.URL, Fields: map[string]string{"status": "status"},
		Webhook: &target.WebhookSpec{URL: cb.URL + "/private/1"},
	}, api.AddWatchOptions{NoVerify: true}); err == nil {
		t.Fatal("allowlist accepted non-matching inline webhook URL")
	} else {
		var apiErr *api.APIError
		if !errors.As(err, &apiErr) || apiErr.Code != http.StatusForbidden {
			t.Fatalf("non-matching inline webhook: err = %v, want 403", err)
		}
	}
	okInline, err := h2.client.AddWatch(ctx, api.WatchSpec{
		Kind: "http.json", Ref: src.URL, Fields: map[string]string{"status": "status"},
		Policy:  api.PolicySpec{EmitInitial: boolPtr(true)},
		Webhook: &target.WebhookSpec{URL: cb.URL + "/public/ok"},
	}, api.AddWatchOptions{})
	if err != nil {
		t.Fatalf("allowlisted inline webhook failed: %v", err)
	}
	eventually(t, "allowlisted inline webhook delivered", func() bool {
		cbMu.Lock()
		defer cbMu.Unlock()
		for _, d := range deliveries {
			if d.path == "/public/ok" && d.auth == "" && d.sig == "" {
				return true
			}
		}
		return false
	})
	_ = okInline
}

func boolPtr(b bool) *bool { return &b }

func TestLateSourceResultNeverCompletesExpiredWatch(t *testing.T) {
	t.Parallel()
	t.Run("poll finishes after expires_at", func(t *testing.T) {
		pollEntered := make(chan struct{})
		releasePoll := make(chan struct{})
		var pollCount atomic.Int32
		src := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			n := pollCount.Add(1)
			w.Header().Set("Content-Type", "application/json")
			if n == 1 {
				// Fast initial verification baseline.
				io.WriteString(w, `{"status":"pending"}`)
				return
			}
			// Second poll blocks until after expires_at, then returns terminal "done".
			if n == 2 {
				close(pollEntered)
				<-releasePoll
			}
			io.WriteString(w, `{"status":"done"}`)
		}))
		defer src.Close()
		var releaseOnce sync.Once
		unblock := func() { releaseOnce.Do(func() { close(releasePoll) }) }
		defer unblock()

		rec := newWakeRecorder(t)
		h := start(t, fmt.Sprintf(`
targets:
  bot: {type: webhook, url: %s}
`, rec.srv.URL))
		ctx := context.Background()

		w, err := h.client.AddWatch(ctx, api.WatchSpec{
			Kind:     "http.json",
			Ref:      src.URL,
			Target:   "bot",
			Fields:   map[string]string{"status": "status"},
			Interval: "30ms",
			TTL:      "1h",
			Policy:   api.PolicySpec{AutoComplete: transition.Match{"status": {In: []string{"done"}}}},
		}, api.AddWatchOptions{})
		if err != nil {
			t.Fatal(err)
		}

		// Wait until poll #2 is in-flight, then wait past expires_at before releasing it.
		select {
		case <-pollEntered:
		case <-time.After(5 * time.Second):
			t.Fatal("poll #2 never started")
		}
		h.pass(2 * time.Hour)
		unblock()

		eventually(t, "watch retired as expired", func() bool {
			got, err := h.client.Watch(ctx, w.ID)
			return err == nil && got.Status == store.Expired
		})
		eventually(t, "exactly one expired wake delivered", func() bool { return len(rec.got()) == 1 })
		time.Sleep(100 * time.Millisecond)

		if wakes := rec.got(); len(wakes) != 1 || wakes[0].Kind != transition.Expired || wakes[0].State["status"] != "pending" {
			t.Fatalf("wakes = %+v, want exactly 1 expired wake with baseline state pending", wakes)
		}
		evs, _, err := h.client.EventsPage(ctx, w.Subject, api.Page{Limit: 10})
		if err != nil || len(evs) != 1 || evs[0].Kind != string(transition.Expired) {
			t.Fatalf("events = %+v (err %v), want exactly 1 expired event", evs, err)
		}
	})

	t.Run("initial probe finishes after expires_at", func(t *testing.T) {
		probeEntered := make(chan struct{})
		releaseProbe := make(chan struct{})
		src := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			close(probeEntered)
			<-releaseProbe
			w.Header().Set("Content-Type", "application/json")
			io.WriteString(w, `{"status":"done"}`)
		}))
		defer src.Close()
		var releaseOnce sync.Once
		unblock := func() { releaseOnce.Do(func() { close(releaseProbe) }) }
		defer unblock()

		rec := newWakeRecorder(t)
		h := start(t, fmt.Sprintf(`
targets:
  bot: {type: webhook, url: %s}
`, rec.srv.URL))
		ctx := context.Background()

		type addRes struct {
			w   api.Watch
			err error
		}
		doneCh := make(chan addRes, 1)
		deadline := time.Now().UTC().Add(time.Hour)
		go func() {
			w, err := h.client.AddWatch(ctx, api.WatchSpec{
				Kind:      "http.json",
				Ref:       src.URL,
				Target:    "bot",
				Fields:    map[string]string{"status": "status"},
				Interval:  "1m",
				ExpiresAt: deadline.Format(time.RFC3339Nano),
				Policy:    api.PolicySpec{AutoComplete: transition.Match{"status": {In: []string{"done"}}}},
			}, api.AddWatchOptions{})
			doneCh <- addRes{w, err}
		}()

		select {
		case <-probeEntered:
		case <-time.After(5 * time.Second):
			t.Fatal("initial probe never started")
		}
		h.pass(2 * time.Hour)
		unblock()

		res := <-doneCh
		if res.err != nil {
			t.Fatalf("AddWatch: %v", res.err)
		}
		if res.w.Status != store.Expired {
			t.Fatalf("late initial probe watch status = %q, want expired", res.w.Status)
		}
		eventually(t, "single expired wake delivered", func() bool { return len(rec.got()) == 1 })
		time.Sleep(80 * time.Millisecond)
		if wakes := rec.got(); len(wakes) != 1 || wakes[0].Kind != transition.Expired || len(wakes[0].State) != 0 {
			t.Fatalf("late initial probe wakes = %+v, want 1 expired wake with empty state", wakes)
		}
	})

	t.Run("relative ttl derives from created_at after slow nonterminal verification", func(t *testing.T) {
		var h *harness
		slow := sync.OnceFunc(func() { h.pass(2 * time.Hour) })
		src := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			slow()
			w.Header().Set("Content-Type", "application/json")
			io.WriteString(w, `{"status":"pending"}`)
		}))
		defer src.Close()

		rec := newWakeRecorder(t)
		h = start(t, fmt.Sprintf(`
targets:
  bot: {type: webhook, url: %s}
`, rec.srv.URL))
		ctx := context.Background()

		// Nonterminal verification takes 2h while --ttl is 1h.
		// Watch must register active with expires_at == created_at + 1h,
		// NOT already expired with expires_at < created_at.
		w, err := h.client.AddWatch(ctx, api.WatchSpec{
			Kind:     "http.json",
			Ref:      src.URL,
			Target:   "bot",
			Fields:   map[string]string{"status": "status"},
			Interval: "1h",
			TTL:      "1h",
		}, api.AddWatchOptions{})
		if err != nil {
			t.Fatalf("AddWatch slow verify + short ttl: %v", err)
		}
		if w.Status != store.Active {
			t.Fatalf("slow-verify relative TTL watch status = %q, want active", w.Status)
		}
		if got := w.ExpiresAt.Sub(w.CreatedAt); got != time.Hour {
			t.Fatalf("expires_at - created_at = %s, want 1h (created=%v expires=%v)", got, w.CreatedAt, w.ExpiresAt)
		}

		// Also verify --no-verify relative TTL sets expires_at == created_at + ttl.
		wNV, err := h.client.AddWatch(ctx, api.WatchSpec{
			Kind:     "http.json",
			Ref:      src.URL,
			Target:   "bot",
			Fields:   map[string]string{"status": "status"},
			Interval: "1h",
			TTL:      "90m",
		}, api.AddWatchOptions{NoVerify: true})
		if err != nil {
			t.Fatalf("AddWatch --no-verify + ttl: %v", err)
		}
		if wNV.Status != store.Active || wNV.ExpiresAt.Sub(wNV.CreatedAt) != 90*time.Minute {
			t.Fatalf("--no-verify watch = %+v, want active with expires_at - created_at == 90m", wNV)
		}

		// The verified watch expires cleanly once its hour is over.
		h.pass(2 * time.Hour)
		eventually(t, "relative ttl watch expired", func() bool {
			got, err := h.client.Watch(ctx, w.ID)
			return err == nil && got.Status == store.Expired
		})
	})

	t.Run("blocked poll overlaps with unwatch --ref", func(t *testing.T) {
		pollEntered := make(chan struct{})
		releasePoll := make(chan struct{})
		var pollCount atomic.Int32
		src := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			n := pollCount.Add(1)
			w.Header().Set("Content-Type", "application/json")
			if n == 1 {
				io.WriteString(w, `{"status":"pending"}`)
				return
			}
			if n == 2 {
				close(pollEntered)
				<-releasePoll
			}
			io.WriteString(w, `{"status":"done"}`)
		}))
		defer src.Close()
		var releaseOnce sync.Once
		unblock := func() { releaseOnce.Do(func() { close(releasePoll) }) }
		defer unblock()

		rec := newWakeRecorder(t)
		h := start(t, fmt.Sprintf(`
targets:
  bot: {type: webhook, url: %s}
`, rec.srv.URL))
		ctx := context.Background()

		w, err := h.client.AddWatch(ctx, api.WatchSpec{
			Kind: "http.json", Ref: src.URL, ExternalRef: "race-cancel",
			Target: "bot", Fields: map[string]string{"status": "status"}, Interval: "30ms",
			Policy: api.PolicySpec{AutoComplete: transition.Match{"status": {In: []string{"done"}}}},
		}, api.AddWatchOptions{})
		if err != nil {
			t.Fatal(err)
		}
		select {
		case <-pollEntered:
		case <-time.After(5 * time.Second):
			t.Fatal("poll #2 never started")
		}
		cancelled, err := h.client.DeleteWatchByRef(ctx, "race-cancel")
		if err != nil || cancelled.Cancelled != 1 {
			t.Fatalf("DeleteWatchByRef = %+v, err %v", cancelled, err)
		}
		unblock()
		time.Sleep(100 * time.Millisecond)

		if wakes := rec.got(); len(wakes) != 0 {
			t.Fatalf("cancelled watch emitted late wakes: %+v", wakes)
		}
		if evs, _, _ := h.client.EventsPage(ctx, w.Subject, api.Page{Limit: 10}); len(evs) != 0 {
			t.Fatalf("cancelled watch wrote late events: %+v", evs)
		}
	})
}

func TestConfigTTLChangeOnDaemonRestart(t *testing.T) {
	t.Parallel()
	src := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, `{"status":"pending"}`)
	}))
	defer src.Close()

	rec := newWakeRecorder(t)
	dir := t.TempDir()
	cfg := func(ttl string) string {
		return fmt.Sprintf(`
targets:
  bot: {type: webhook, url: %s}
watches:
  - id: bounded
    kind: http.json
    ref: %s
    target: bot
    fields: {status: status}
    interval: 1h
    ttl: %s
`, rec.srv.URL, src.URL, ttl)
	}

	h := startIn(t, dir, cfg("1h"), quiet())
	w1, err := h.client.Watch(context.Background(), "bounded")
	if err != nil || w1.Status != store.Active {
		t.Fatalf("initial config watch = %+v, err %v", w1, err)
	}
	h.stop()

	// Restart with ttl shortened from 1h to 100ms; expires_at must update to
	// created_at + 100ms and retire promptly.
	h = startIn(t, dir, cfg("100ms"), quiet())
	eventually(t, "shortened config watch expired after restart", func() bool {
		w2, err := h.client.Watch(context.Background(), "bounded")
		return err == nil && w2.Status == store.Expired
	})
	eventually(t, "expired wake delivered after config TTL shorten", func() bool { return len(rec.got()) == 1 })
	if got := rec.got()[0]; got.Kind != transition.Expired {
		t.Fatalf("wake = %+v, want kind=expired", got)
	}
}

func TestCancelByRefIdempotencyStopsPollingAndRequiresAuthOverTCP(t *testing.T) {
	t.Setenv("ROUSE_TOKEN", "ctrl-secret")

	var pollsA, pollsB atomic.Int32
	src := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/a") {
			pollsA.Add(1)
		} else {
			pollsB.Add(1)
		}
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, `{"status":"open"}`)
	}))
	defer src.Close()

	rec := newWakeRecorder(t)
	h := start(t, fmt.Sprintf(`
targets:
  bot: {type: webhook, url: %s}
`, rec.srv.URL))
	ctx := context.Background()

	// Unauthenticated TCP DELETE /api/v1/watches?ref=... must be rejected with 401.
	req, _ := http.NewRequestWithContext(ctx, http.MethodDelete, h.base+"/api/v1/watches?ref=batch-1", nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("unauthenticated DELETE /api/v1/watches?ref=batch-1: status %d, want 401", resp.StatusCode)
	}

	httpClient := api.NewClient(h.base, "ctrl-secret", "")

	w1, err := httpClient.AddWatch(ctx, api.WatchSpec{
		Kind: "http.json", Ref: src.URL + "/a", ExternalRef: "batch-1",
		Target: "bot", Fields: map[string]string{"status": "status"}, Interval: "25ms",
	}, api.AddWatchOptions{})
	if err != nil {
		t.Fatal(err)
	}
	w2, err := httpClient.AddWatch(ctx, api.WatchSpec{
		Kind: "http.json", Ref: src.URL + "/b", ExternalRef: "batch-2",
		Target: "bot", Fields: map[string]string{"status": "status"}, Interval: "25ms",
	}, api.AddWatchOptions{})
	if err != nil {
		t.Fatal(err)
	}

	byRef, err := httpClient.WatchesFiltered(ctx, api.WatchListOptions{Ref: "batch-1"})
	if err != nil || len(byRef) != 1 || byRef[0].ID != w1.ID {
		t.Fatalf("WatchesFiltered(batch-1) = %+v (err %v)", byRef, err)
	}

	eventually(t, "w1 actively polling", func() bool { return pollsA.Load() >= 2 })

	res, err := httpClient.DeleteWatchByRef(ctx, "batch-1")
	if err != nil {
		t.Fatalf("DeleteWatchByRef(batch-1): %v", err)
	}
	if res.Ref != "batch-1" || res.Cancelled != 1 || len(res.IDs) != 1 || res.IDs[0] != w1.ID {
		t.Fatalf("DeleteWatchByRef = %+v, want 1 cancelled (%s)", res, w1.ID)
	}

	res2, err := httpClient.DeleteWatchByRef(ctx, "batch-1")
	if err != nil {
		t.Fatalf("second DeleteWatchByRef: %v", err)
	}
	if res2.Cancelled != 0 || len(res2.IDs) != 0 {
		t.Fatalf("second DeleteWatchByRef = %+v, want cancelled=0", res2)
	}

	eventually(t, "the last poll of the cancelled watch to end", func() bool { return !h.hasPoller(w1.ID) })
	frozenA := pollsA.Load()
	pollsBBefore := pollsB.Load()
	time.Sleep(100 * time.Millisecond)
	if afterA := pollsA.Load(); afterA != frozenA {
		t.Fatalf("cancelled watch w1 kept polling: %d -> %d", frozenA, afterA)
	}
	eventually(t, "the unrelated watch w2 to keep polling", func() bool { return pollsB.Load() > pollsBBefore })

	ifExistsReq, _ := http.NewRequestWithContext(ctx, http.MethodDelete, h.base+"/api/v1/watches/"+w1.ID+"?if_exists=true", nil)
	ifExistsReq.Header.Set("Authorization", "Bearer ctrl-secret")
	ifExistsResp, err := http.DefaultClient.Do(ifExistsReq)
	if err != nil {
		t.Fatal(err)
	}
	ifExistsResp.Body.Close()
	if ifExistsResp.StatusCode != http.StatusNoContent {
		t.Fatalf("DELETE missing watch with if_exists=true: status %d, want 204", ifExistsResp.StatusCode)
	}
	_ = w2
}
