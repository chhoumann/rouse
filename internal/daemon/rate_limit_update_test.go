package daemon

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/chhoumann/rouse/internal/api"
	"github.com/chhoumann/rouse/internal/fakegithub"
)

func TestAPIUpdateWatchIntervalEndToEnd(t *testing.T) {
	t.Parallel()
	gh := fakegithub.New()
	defer gh.Close()
	gh.SetIssue("acme/app#10", func(i *fakegithub.Issue) { i.State = "open" })
	gh.SetIssue("acme/app#11", func(i *fakegithub.Issue) { i.State = "open" })
	gh.SetIssue("acme/app#12", func(i *fakegithub.Issue) { i.State = "closed" })

	h := start(t, fmt.Sprintf(`
github_api_url: %s
targets:
  a: {type: exec, command: ["true"]}
watches:
  - id: cfg-issue
    kind: github.issue
    ref: acme/app#11
    target: a
    interval: 1h
`, gh.URL))

	ctx := t.Context()

	// Register an active API watch with 1h interval.
	w := h.watch(api.WatchSpec{
		Kind:        "github.issue",
		Ref:         "acme/app#10",
		ExternalRef: "factory-10",
		Target:      "a",
		Interval:    "1h",
		OnceDone:    true,
	})
	origCreated := w.CreatedAt

	// Shrink interval in place (1h -> 30ms): preserves ID/ref/created_at, wakes pollLoop,
	// and observes a state change right away without waiting an hour.
	gh.SetIssue("acme/app#10", func(i *fakegithub.Issue) { i.Labels = []string{"triaged"} })
	updated, err := h.client.UpdateWatch(ctx, w.ID, api.WatchPatch{Interval: "30ms"})
	if err != nil {
		t.Fatalf("UpdateWatch(30ms): %v", err)
	}
	if updated.ID != w.ID || updated.Ref != "factory-10" || !updated.CreatedAt.Equal(origCreated) || updated.Spec.Interval != "30ms" {
		t.Fatalf("updated watch = %+v, want preserved ID/ref/created_at and interval 30ms", updated)
	}
	eventually(t, "shrunk watch to observe label change", func() bool {
		return len(h.events("github.issue:acme/app#10")) == 1
	})

	// Extend interval in place (30ms -> 2h) while polling concurrently under -race:
	// preserves history and pushes next_poll_at ~2h out.
	var wg sync.WaitGroup
	for _, iv := range []string{"40ms", "50ms", "2h"} {
		wg.Add(1)
		go func(iv string) {
			defer wg.Done()
			_, _ = h.client.UpdateWatch(ctx, w.ID, api.WatchPatch{Interval: iv})
		}(iv)
	}
	wg.Wait()
	final, err := h.client.UpdateWatch(ctx, w.ID, api.WatchPatch{Interval: "2h"})
	if err != nil {
		t.Fatalf("UpdateWatch(2h): %v", err)
	}
	if final.Spec.Interval != "2h" || final.NextPollAt.Sub(final.LastPollAt) < time.Hour {
		t.Fatalf("extended watch = %+v, want interval=2h and next_poll_at ~2h after last_poll_at", final)
	}
	if evs := h.events("github.issue:acme/app#10"); len(evs) != 1 {
		t.Fatalf("events lost across updates: got %d, want 1", len(evs))
	}

	// Reject invalid intervals (400), unknown fields (400), missing watch (404), config watch (409), completed watch (409).
	for _, bad := range []string{"", "0s", "-5m", "500us", "not-a-dur"} {
		_, err := h.client.UpdateWatch(ctx, w.ID, api.WatchPatch{Interval: bad})
		var apiErr *api.APIError
		if !errors.As(err, &apiErr) || apiErr.Code != http.StatusBadRequest {
			t.Errorf("UpdateWatch(%q): err = %v, want 400", bad, err)
		}
	}
	if _, err := h.client.UpdateWatch(ctx, "w_missing", api.WatchPatch{Interval: "1h"}); !api.IsNotFound(err) {
		t.Errorf("UpdateWatch(missing): err = %v, want 404", err)
	}
	if _, err := h.client.UpdateWatch(ctx, "cfg-issue", api.WatchPatch{Interval: "1h"}); err == nil {
		t.Error("UpdateWatch(config watch) succeeded, want 409")
	} else {
		var apiErr *api.APIError
		if !errors.As(err, &apiErr) || apiErr.Code != http.StatusConflict {
			t.Errorf("UpdateWatch(config watch): err = %v, want 409", err)
		}
	}

	// Complete a watch via --once-done and confirm PATCH returns 409 Conflict.
	doneW := h.watch(api.WatchSpec{Kind: "github.issue", Ref: "acme/app#12", Target: "a", Interval: "1h", OnceDone: true})
	if doneW.Status != "completed" {
		t.Fatalf("closed issue watch status = %q, want completed", doneW.Status)
	}
	if _, err := h.client.UpdateWatch(ctx, doneW.ID, api.WatchPatch{Interval: "15m"}); err == nil {
		t.Error("UpdateWatch(completed watch) succeeded, want 409")
	} else {
		var apiErr *api.APIError
		if !errors.As(err, &apiErr) || apiErr.Code != http.StatusConflict {
			t.Errorf("UpdateWatch(completed watch): err = %v, want 409", err)
		}
	}

	// Unknown JSON field on PATCH is rejected with 400.
	srv := httptest.NewServer(h.d.handler(false))
	defer srv.Close()
	req, _ := http.NewRequest(http.MethodPatch, srv.URL+"/api/v1/watches/"+w.ID, bytes.NewBufferString(`{"interval":"1h","extra":1}`))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("unknown field PATCH status = %d, want 400", resp.StatusCode)
	}
}

func TestStatusRateLimitExposureAndTransitionLogs(t *testing.T) {
	t.Parallel()
	var clockMu sync.Mutex
	var clk func() time.Time
	ghNow := func() time.Time {
		clockMu.Lock()
		fn := clk
		clockMu.Unlock()
		if fn != nil {
			return fn()
		}
		return time.Now().UTC()
	}

	gh := fakegithub.New()
	defer gh.Close()
	gh.Limit(3, time.Hour, ghNow)
	gh.SetRun("acme/app#1", func(r *fakegithub.Run) { r.Status = "in_progress"; r.HeadSHA = "a1" })
	gh.SetRun("acme/app#2", func(r *fakegithub.Run) { r.Status = "in_progress"; r.HeadSHA = "a2" })
	gh.SetIssue("acme/app#3", func(i *fakegithub.Issue) { i.State = "open" })

	var logs syncBuffer
	opts := quiet()
	opts.Log = slog.New(slog.NewTextHandler(&logs, nil))
	bot := newWakeRecorder(t)
	h := startIn(t, t.TempDir(), fmt.Sprintf(`
github_api_url: %s
targets:
  bot: {type: webhook, url: %s}
`, gh.URL, bot.srv.URL), opts)
	clockMu.Lock()
	clk = h.clock.now
	clockMu.Unlock()

	ctx := t.Context()

	// 1. Before any GitHub poll: paused=false and remaining is omitted (nil).
	st, err := h.client.Status(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if st.RateLimit.Paused || st.RateLimit.Remaining != nil || st.RateLimit.Limit != 0 {
		t.Fatalf("initial rate_limit status = %+v, want unpaused and unobserved", st.RateLimit)
	}

	// 2. Register 2 github.run watches (each 1 req -> spends 2 of 3) + 1 http.json hitting gh.URL
	//    with the same GITHUB_TOKEN (spends 3rd of 3 -> triggers proactive pause!).
	w1 := h.watch(api.WatchSpec{Kind: "github.run", Ref: "acme/app#1", Target: "bot", Interval: "20ms"})
	st, err = h.client.Status(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if st.RateLimit.Paused || st.RateLimit.Limit != 3 || st.RateLimit.Remaining == nil || *st.RateLimit.Remaining != 2 {
		t.Fatalf("after 1st watch: rate_limit = %+v, want paused=false remaining=2/3", st.RateLimit)
	}

	// Unchanged polls of w1 return 304 and must NOT burn quota.
	h.polled(w1.ID)
	h.polled(w1.ID)
	st, _ = h.client.Status(ctx)
	if st.RateLimit.Remaining == nil || *st.RateLimit.Remaining != 2 || gh.NotModified() == 0 {
		t.Fatalf("304 polls spent quota: rate_limit=%+v notModified=%d", st.RateLimit, gh.NotModified())
	}

	// Register w2 (spends 2nd point -> remaining=1) and same-token http.json watch (spends 3rd -> remaining=0, paused=true!).
	_ = h.watch(api.WatchSpec{Kind: "github.run", Ref: "acme/app#2", Target: "bot", Interval: "20ms"})
	_ = h.watch(api.WatchSpec{
		Kind:     "http.json",
		Ref:      gh.URL + "/repos/acme/app/issues/3",
		Fields:   map[string]string{"state": "state"},
		Headers:  map[string]string{"Authorization": "Bearer test-token"},
		Target:   "bot",
		Interval: "20ms",
	})

	// Status immediately reports paused=true, remaining=0, limit=3, rate_limited_until, reset_at.
	eventually(t, "status to report paused", func() bool {
		st, err = h.client.Status(ctx)
		return err == nil && st.RateLimit.Paused
	})
	if st.RateLimit.Remaining == nil || *st.RateLimit.Remaining != 0 || st.RateLimit.Limit != 3 ||
		st.RateLimit.RateLimitedUntil.IsZero() || st.RateLimit.ResetAt.IsZero() {
		t.Fatalf("paused rate_limit status = %+v", st.RateLimit)
	}
	// Verify JSON wire field names for revos-alert-health / Lookout.
	raw, _ := json.Marshal(st)
	for _, field := range []string{`"rate_limit"`, `"paused":true`, `"rate_limited_until"`, `"remaining":0`, `"limit":3`, `"reset_at"`} {
		if !strings.Contains(string(raw), field) {
			t.Errorf("status JSON missing %s:\n%s", field, raw)
		}
	}

	// Wait a beat so multiple watches hit the paused cooldown; confirm exactly ONE paused transition log and ZERO error wakes.
	eventually(t, "rate limit recorded on watch", func() bool {
		return strings.Contains(h.get(w1.ID).LastError, "rate limited")
	})
	if got := strings.Count(logs.String(), `msg="github rate limit paused"`); got != 1 {
		t.Fatalf("logged %d paused transitions, want exactly 1:\n%s", got, logs.String())
	}
	if wakes := bot.got(); len(wakes) != 0 {
		t.Fatalf("rate limit emitted spurious wakes: %+v", wakes)
	}

	// 3. Advance clock past reset: watches resume, status clears paused, and exactly ONE resumed transition is logged.
	h.pass(time.Hour + time.Second)
	var recovered atomic.Bool
	eventually(t, "rate limit recovery", func() bool {
		st, err = h.client.Status(ctx)
		if err == nil && !st.RateLimit.Paused && st.RateLimit.Remaining != nil && *st.RateLimit.Remaining > 0 &&
			strings.Contains(logs.String(), `msg="github rate limit resumed"`) {
			recovered.Store(true)
			return true
		}
		return false
	})
	if !recovered.Load() {
		t.Fatal("did not recover from rate limit")
	}
	if got := strings.Count(logs.String(), `msg="github rate limit resumed"`); got != 1 {
		t.Fatalf("logged %d resumed transitions, want exactly 1:\n%s", got, logs.String())
	}
}

func TestStatusRateLimitDoesNotFabricateUsedWhenOmitted(t *testing.T) {
	t.Parallel()
	reset := time.Now().UTC().Add(time.Hour).Truncate(time.Second)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Sends X-RateLimit-Remaining and Reset, but omits X-RateLimit-Used and X-RateLimit-Limit.
		w.Header().Set("X-RateLimit-Remaining", "42")
		w.Header().Set("X-RateLimit-Reset", fmt.Sprint(reset.Unix()))
		w.Write([]byte(`{"status":"in_progress","conclusion":"","head_sha":"abc"}`))
	}))
	defer srv.Close()

	h := start(t, fmt.Sprintf(`
github_api_url: %s
targets:
  a: {type: exec, command: ["true"]}
`, srv.URL))
	_ = h.watch(api.WatchSpec{Kind: "github.run", Ref: "acme/app#1", Target: "a", Interval: "1h"})

	st, err := h.client.Status(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if st.RateLimit.Remaining == nil || *st.RateLimit.Remaining != 42 {
		t.Fatalf("remaining = %v, want 42", st.RateLimit.Remaining)
	}
	if st.RateLimit.Used != nil {
		t.Fatalf("status fabricated used=%d when X-RateLimit-Used and X-RateLimit-Limit were omitted", *st.RateLimit.Used)
	}
}

// GitHub refuses one core endpoint while another, in a window that resets
// later, still has quota. Status and the log must explain the pause.
func TestStatusAndLogReportTheExhaustedCoreWindow(t *testing.T) {
	t.Parallel()
	spentReset := time.Now().UTC().Add(20 * time.Minute).Truncate(time.Second)
	healthyReset := spentReset.Add(21 * time.Minute)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		remaining, reset, code, body := 0, spentReset, http.StatusForbidden, `{"message":"API rate limit exceeded"}`
		if strings.Contains(r.URL.Path, "/commits/") {
			remaining, reset, code, body = 4693, healthyReset, http.StatusOK, `{"sha":"abc"}`
		}
		w.Header().Set("X-RateLimit-Resource", "core")
		w.Header().Set("X-RateLimit-Limit", "5000")
		w.Header().Set("X-RateLimit-Remaining", fmt.Sprint(remaining))
		w.Header().Set("X-RateLimit-Used", fmt.Sprint(5000-remaining))
		w.Header().Set("X-RateLimit-Reset", fmt.Sprint(reset.Unix()))
		w.WriteHeader(code)
		w.Write([]byte(body))
	}))
	defer srv.Close()

	var logs syncBuffer
	opts := quiet()
	opts.Log = slog.New(slog.NewTextHandler(&logs, nil))
	h := startIn(t, t.TempDir(), fmt.Sprintf(`
github_api_url: %s
targets:
  a: {type: exec, command: ["true"]}
`, srv.URL), opts)
	h.watch(api.WatchSpec{
		Kind:     "http.json",
		Ref:      srv.URL + "/repos/acme/app/commits/main",
		Fields:   map[string]string{"sha": "sha"},
		Headers:  map[string]string{"Authorization": "Bearer test-token"},
		Target:   "a",
		Interval: "1h",
	})
	h.watchNoVerify(api.WatchSpec{Kind: "github.run", Ref: "acme/app#1", Target: "a", Interval: "1h"})

	var rl api.RateLimitHealth
	eventually(t, "status to report paused", func() bool {
		st, err := h.client.Status(t.Context())
		rl = st.RateLimit
		return err == nil && rl.Paused
	})
	if rl.Remaining == nil || *rl.Remaining != 0 || rl.Used == nil || *rl.Used != 5000 || rl.Limit != 5000 ||
		!rl.ResetAt.Equal(spentReset) || !rl.RateLimitedUntil.Equal(spentReset) {
		raw, _ := json.Marshal(rl)
		t.Errorf("paused rate_limit = %s, want the exhausted window that resets at %v", raw, spentReset)
	}
	at := spentReset.Format(time.RFC3339)
	want := fmt.Sprintf(`msg="github rate limit paused" until=%s remaining=0 limit=5000 used=5000 reset_at=%s`, at, at)
	eventually(t, "the pause to be logged", func() bool { return strings.Contains(logs.String(), "github rate limit paused") })
	if !strings.Contains(logs.String(), want) {
		t.Errorf("no log line with %s:\n%s", want, logs.String())
	}
}
