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
`, rec.srv.URL))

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
		_, err := h.client.AddWatchWithOptions(ctx, tc.spec, api.AddWatchOptions{NoVerify: true})
		var apiErr *api.APIError
		if !errors.As(err, &apiErr) || apiErr.Code != http.StatusBadRequest {
			t.Errorf("%s: err = %v, want 400 Bad Request", tc.name, err)
		}
	}

	// Register watch with interval (1h) MUCH longer than ttl (150ms) and both target + inline webhook.
	// Proves pollLoop wakes up on NextExpiryAt instead of waiting for NextPollAt.
	w, err := h.client.AddWatch(ctx, api.WatchSpec{
		Kind:        "http.json",
		Ref:         src.URL,
		ExternalRef: "ttl-case-1",
		Target:      "bot",
		Webhook: &target.WebhookSpec{
			URL:        cb.URL + "/expire-hook",
			Bearer:     "env:EXP_BEARER",
			Body:       json.RawMessage(`{"outcome":"matched","delivery_id":"{{delivery_id}}"}`),
			ExpireBody: json.RawMessage(`{"outcome":"expired","delivery_id":"{{delivery_id}}","ref":"{{ref}}","kind":"{{kind}}"}`),
		},
		Fields:   map[string]string{"status": "status"},
		Interval: "1h",
		TTL:      "150ms",
	})
	if err != nil {
		t.Fatalf("AddWatch with ttl: %v", err)
	}
	if w.ExpiresAt.IsZero() || w.Ref != "ttl-case-1" {
		t.Fatalf("registered watch = %+v, want non-zero ExpiresAt and Ref", w)
	}

	// Wait for watch to retire to expired and deliver to both bot and inline webhook.
	eventually(t, "watch expired", func() bool {
		got, err := h.client.Watch(ctx, w.ID)
		return err == nil && got.Status == store.Expired
	})
	eventually(t, "bot received expired wake", func() bool { return len(rec.got()) == 1 })
	eventually(t, "inline webhook received expire body", func() bool {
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
		t.Fatalf("inline webhook expire payload = %#v", payload)
	}
	if hdr.Get("Authorization") != "Bearer exp-bearer-tok" || hdr.Get("Idempotency-Key") == "" || payload["delivery_id"] != hdr.Get("Idempotency-Key") {
		t.Fatalf("inline webhook expire headers = %v payload = %#v", hdr, payload)
	}

	// Ensure zero leaked polls happen after expiry.
	pollsAtExpiry := polls.Load()
	time.Sleep(150 * time.Millisecond)
	if after := polls.Load(); after != pollsAtExpiry {
		t.Fatalf("polled %d times after expiry (at=%d after=%d)", after-pollsAtExpiry, pollsAtExpiry, after)
	}

	// Verify status counts include expired watches.
	st, err := h.client.Status(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if st.Watches[store.Expired] != 1 {
		t.Fatalf("status watches = %+v, want 1 expired", st.Watches)
	}
}

func TestInlineWebhookCallbackWithoutNamedTargetsRetriesAndNeverStoresRawSecrets(t *testing.T) {
	const (
		rawBearer = "raw-bearer-secret-xyz-987"
		rawHMAC   = "raw-hmac-secret-uvw-654"
		rawFile   = "raw-file-header-secret-321"
		rawQuery  = "raw-query-param-secret-111"
	)
	t.Setenv("INLINE_BEARER_ENV", rawBearer)
	t.Setenv("INLINE_HMAC_ENV", rawHMAC)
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
	failAttempts := 2
	cb := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		cbMu.Lock()
		deliveries = append(deliveries, delivery{
			method: r.Method,
			auth:   r.Header.Get("Authorization"),
			apiKey: r.Header.Get("X-Secret-Key"),
			sig:    r.Header.Get("X-Rouse-Signature"),
			idem:   r.Header.Get("Idempotency-Key"),
			kind:   r.Header.Get("X-Rouse-Kind"),
			ref:    r.Header.Get("X-Rouse-Ref"),
			body:   body,
		})
		shouldFail := failAttempts > 0
		if shouldFail {
			failAttempts--
		}
		cbMu.Unlock()
		if shouldFail {
			// Echo secrets back in 503 body to prove error logging/outbox redacts them!
			w.WriteHeader(http.StatusServiceUnavailable)
			fmt.Fprintf(w, "boom %s %s %s", r.Header.Get("Authorization"), r.Header.Get("X-Secret-Key"), r.URL.RawQuery)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer cb.Close()

	// Capture daemon logs and start daemon with ZERO configured targets!
	dir := t.TempDir()
	var logBuf syncBuffer
	opts := Options{
		Version:     "test",
		Log:         slog.New(slog.NewTextHandler(&logBuf, nil)),
		BackoffBase: 20 * time.Millisecond,
		BackoffMax:  50 * time.Millisecond,
	}
	h := startIn(t, dir, ``, opts)
	ctx := context.Background()

	w, err := h.client.AddWatch(ctx, api.WatchSpec{
		Kind:        "http.json",
		Ref:         src.URL,
		ExternalRef: "verify-42",
		Webhook: &target.WebhookSpec{
			URL:           cb.URL + "/api/items/42/verify?key=" + rawQuery,
			Method:        http.MethodPatch,
			Headers:       map[string]string{"X-Caller": "rouse-e2e"},
			Bearer:        "env:INLINE_BEARER_ENV",
			SecretHeaders: map[string]string{"X-Secret-Key": "file:" + secFile},
			Secret:        "env:INLINE_HMAC_ENV",
			Body:          json.RawMessage(`{"verified":true,"delivery_id":"{{delivery_id}}","ref":"{{ref}}","watch_id":"{{watch_id}}","kind":"{{kind}}"}`),
		},
		Fields:   map[string]string{"status": "status"},
		Interval: "30ms",
		Policy:   api.PolicySpec{AutoComplete: transition.Match{"status": {In: []string{"done"}}}},
	})
	if err != nil {
		t.Fatalf("AddWatch with inline webhook only: %v", err)
	}
	// API response must redact query string in webhook URL and must never expose raw secrets.
	if strings.Contains(w.Spec.Webhook.URL, rawQuery) || !strings.Contains(w.Spec.Webhook.URL, "?redacted") {
		t.Fatalf("API watch webhook URL not redacted: %q", w.Spec.Webhook.URL)
	}

	// Trigger completion transition.
	srcMu.Lock()
	statusVal = "done"
	srcMu.Unlock()

	eventually(t, "inline webhook delivered after 5xx retries", func() bool {
		rows, err := h.client.Outbox(ctx, store.Delivered, 10)
		return err == nil && len(rows) == 1
	})

	cbMu.Lock()
	got := append([]delivery(nil), deliveries...)
	cbMu.Unlock()
	if len(got) != 3 {
		t.Fatalf("got %d attempts, want 3 (2 failures + 1 success)", len(got))
	}
	for i, d := range got {
		if d.method != http.MethodPatch {
			t.Errorf("attempt %d method = %q, want PATCH", i, d.method)
		}
		if d.auth != "Bearer "+rawBearer {
			t.Errorf("attempt %d auth = %q", i, d.auth)
		}
		if d.apiKey != rawFile {
			t.Errorf("attempt %d X-Secret-Key = %q", i, d.apiKey)
		}
		if d.idem == "" || d.idem != got[0].idem {
			t.Errorf("attempt %d Idempotency-Key = %q, want deterministic %q", i, d.idem, got[0].idem)
		}
		if d.kind != "substantive" || d.ref != "verify-42" {
			t.Errorf("attempt %d kind=%q ref=%q", i, d.kind, d.ref)
		}
		mac := hmac.New(sha256.New, []byte(rawHMAC))
		mac.Write(d.body)
		if wantSig := "sha256=" + hex.EncodeToString(mac.Sum(nil)); d.sig != wantSig {
			t.Errorf("attempt %d sig = %q, want %q", i, d.sig, wantSig)
		}
		var bodyMap map[string]any
		if err := json.Unmarshal(d.body, &bodyMap); err != nil {
			t.Fatalf("attempt %d invalid JSON body: %v", i, err)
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
			t.Fatalf("SECURITY VIOLATION: raw secret %q found in SQLite database dump", secret)
		}
		if strings.Contains(logText, secret) {
			t.Fatalf("SECURITY VIOLATION: raw secret %q found in daemon logs", secret)
		}
	}
	if strings.Contains(logText, rawQuery) {
		t.Fatalf("SECURITY VIOLATION: URL query secret %q found in daemon logs", rawQuery)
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
	})
	if err != nil {
		t.Fatal(err)
	}
	w2, err := httpClient.AddWatch(ctx, api.WatchSpec{
		Kind: "http.json", Ref: src.URL + "/b", ExternalRef: "batch-2",
		Target: "bot", Fields: map[string]string{"status": "status"}, Interval: "25ms",
	})
	if err != nil {
		t.Fatal(err)
	}

	// Lookup by ref returns only matching watches.
	byRef, err := httpClient.WatchesByRef(ctx, "batch-1")
	if err != nil || len(byRef) != 1 || byRef[0].ID != w1.ID {
		t.Fatalf("WatchesByRef(batch-1) = %+v (err %v)", byRef, err)
	}

	// Wait until w1 has polled at least twice.
	eventually(t, "w1 actively polling", func() bool { return pollsA.Load() >= 2 })

	// Cancel by ref over authenticated HTTP API.
	res, err := httpClient.DeleteWatchByRef(ctx, "batch-1")
	if err != nil {
		t.Fatalf("DeleteWatchByRef(batch-1): %v", err)
	}
	if res.Ref != "batch-1" || res.Cancelled != 1 || len(res.IDs) != 1 || res.IDs[0] != w1.ID {
		t.Fatalf("DeleteWatchByRef = %+v, want 1 cancelled (%s)", res, w1.ID)
	}

	// Idempotent second cancel returns 200 OK with cancelled: 0.
	res2, err := httpClient.DeleteWatchByRef(ctx, "batch-1")
	if err != nil {
		t.Fatalf("second DeleteWatchByRef: %v", err)
	}
	if res2.Cancelled != 0 || len(res2.IDs) != 0 {
		t.Fatalf("second DeleteWatchByRef = %+v, want cancelled=0", res2)
	}

	// Polling for w1 stops immediately while w2 keeps polling.
	time.Sleep(40 * time.Millisecond)
	frozenA := pollsA.Load()
	pollsBBefore := pollsB.Load()
	time.Sleep(100 * time.Millisecond)
	if afterA := pollsA.Load(); afterA != frozenA {
		t.Fatalf("cancelled watch w1 kept polling: %d -> %d", frozenA, afterA)
	}
	if afterB := pollsB.Load(); afterB <= pollsBBefore {
		t.Fatalf("unrelated watch w2 stopped polling: %d -> %d", pollsBBefore, afterB)
	}

	// DELETE /api/v1/watches/{id}?if_exists=true is idempotent for missing IDs.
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
