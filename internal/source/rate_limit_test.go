package source

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/chhoumann/rouse/internal/fakegithub"
)

func TestCacheDropsUnvalidatedEntriesOnSealAndRefreshes304Validators(t *testing.T) {
	var mode atomic.Int32 // 0 = initial 200, 1 = 304 with refreshed validators, 2 = 304 expecting refreshed validators, 3 = 200 new body
	var seenINM, seenIMS atomic.Value
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/no-validators" {
			w.Write([]byte(`{"ok":true}`))
			return
		}
		seenINM.Store(r.Header.Get("If-None-Match"))
		seenIMS.Store(r.Header.Get("If-Modified-Since"))
		switch mode.Load() {
		case 0:
			w.Header().Set("ETag", `"e1"`)
			w.Header().Set("Last-Modified", "Mon, 01 Jan 2026 00:00:00 GMT")
			w.Write([]byte(`{"v":1}`))
		case 1:
			if r.Header.Get("If-None-Match") != `"e1"` || r.Header.Get("If-Modified-Since") != "Mon, 01 Jan 2026 00:00:00 GMT" {
				w.WriteHeader(http.StatusPreconditionFailed)
				return
			}
			w.Header().Set("ETag", `"e1-refreshed"`)
			w.Header().Set("Last-Modified", "Mon, 01 Jan 2026 00:05:00 GMT")
			w.WriteHeader(http.StatusNotModified)
		case 2:
			if r.Header.Get("If-None-Match") != `"e1-refreshed"` || r.Header.Get("If-Modified-Since") != "Mon, 01 Jan 2026 00:05:00 GMT" {
				w.WriteHeader(http.StatusPreconditionFailed)
				return
			}
			w.WriteHeader(http.StatusNotModified)
		default:
			w.Header().Set("ETag", `"e2"`)
			w.Header().Set("Last-Modified", "Mon, 01 Jan 2026 00:10:00 GMT")
			w.Write([]byte(`{"v":2}`))
		}
	}))
	defer srv.Close()

	f := fetcher()

	// Entries without ETag or Last-Modified are dropped on Seal so unvalidated bodies do not linger in RAM.
	cNoVal := (*Cache)(nil).Next()
	if _, fresh, err := f.Get(ctx, cNoVal, srv.URL+"/no-validators", nil); err != nil || !fresh {
		t.Fatalf("no-validators poll: fresh=%v err=%v", fresh, err)
	}
	cNoVal.Seal()
	if len(cNoVal.entries) != 0 {
		t.Fatalf("Seal kept %d unvalidated cache entries, want 0", len(cNoVal.entries))
	}

	// Validated entries survive Seal, refresh validators on 304, and update body/ETag on 200.
	c := (*Cache)(nil).Next()
	obs, changed, err := PollJSON(ctx, f, c, srv.URL+"/validated", nil, map[string]string{"v": "v"})
	if err != nil || !changed || len(c.entries) != 1 || obs["v"] == nil {
		t.Fatalf("initial poll: obs=%v changed=%v err=%v entries=%d", obs, changed, err, len(c.entries))
	}
	c.Seal()

	mode.Store(1)
	c = c.Next()
	if _, changed, err := PollJSON(ctx, f, c, srv.URL+"/validated", nil, map[string]string{"v": "v"}); err != nil || changed {
		t.Fatalf("first 304: changed=%v err=%v", changed, err)
	}
	c.Seal()

	mode.Store(2)
	c = c.Next()
	if _, changed, err := PollJSON(ctx, f, c, srv.URL+"/validated", nil, map[string]string{"v": "v"}); err != nil || changed {
		t.Fatalf("second 304 with refreshed validators: changed=%v err=%v (sent INM=%v IMS=%v)", changed, err, seenINM.Load(), seenIMS.Load())
	}
	c.Seal()

	mode.Store(3)
	c = c.Next()
	obs, changed, err = PollJSON(ctx, f, c, srv.URL+"/validated", nil, map[string]string{"v": "v"})
	if err != nil || !changed || obs["v"] == nil {
		t.Fatalf("200 invalidation poll: obs=%v changed=%v err=%v", obs, changed, err)
	}
	c.Seal()
	if e, ok := c.load(srv.URL + "/validated"); !ok || e.etag != `"e2"` {
		t.Fatalf("cached entry after 200 = %+v (ok=%v), want etag \"e2\"", e, ok)
	}
}

func TestGitHubRateLimitStatusAndTransitions(t *testing.T) {
	nowMu := sync.Mutex{}
	now := time.Date(2026, 12, 27, 9, 0, 0, 0, time.UTC)
	getNow := func() time.Time {
		nowMu.Lock()
		defer nowMu.Unlock()
		return now
	}
	advance := func(d time.Duration) {
		nowMu.Lock()
		now = now.Add(d)
		nowMu.Unlock()
	}

	srv := fakegithub.New()
	defer srv.Close()
	srv.Limit(2, time.Hour, getNow)
	srv.SetRun("acme/app#1", func(r *fakegithub.Run) { r.Status = "in_progress"; r.HeadSHA = "a1" })
	srv.SetRun("acme/app#2", func(r *fakegithub.Run) { r.Status = "in_progress"; r.HeadSHA = "a2" })
	srv.SetRun("acme/app#3", func(r *fakegithub.Run) { r.Status = "in_progress"; r.HeadSHA = "a3" })

	var transMu sync.Mutex
	var transitions []RateLimitStatus
	g := &GitHub{
		BaseURL: srv.URL,
		Fetcher: NewFetcher(getNow),
		Token:   &Token{token: "tok"},
		OnRateLimit: func(st RateLimitStatus) {
			transMu.Lock()
			transitions = append(transitions, st)
			transMu.Unlock()
		},
	}

	// Before any poll: not observed, not paused.
	if st := g.RateLimitStatus(); st.Observed || st.Paused || st.Limit != 0 {
		t.Fatalf("initial status = %+v, want unobserved & unpaused", st)
	}

	// Poll 1: spends 1 of 2.
	c1 := (*Cache)(nil).Next()
	if _, _, err := g.Run(ctx, c1, Ref{Owner: "acme", Repo: "app", Number: 1}); err != nil {
		t.Fatal(err)
	}
	c1.Seal()
	if st := g.RateLimitStatus(); !st.Observed || st.Paused || st.Limit != 2 || st.Remaining != 1 || st.Used != 1 || !st.ResetAt.Equal(now.Add(time.Hour)) {
		t.Fatalf("after 1st poll: status = %+v", st)
	}

	// Repeat poll 1: 304 spends 0 quota.
	if _, changed, err := g.Run(ctx, c1.Next(), Ref{Owner: "acme", Repo: "app", Number: 1}); err != nil || changed {
		t.Fatalf("304 poll: changed=%v err=%v", changed, err)
	}
	if st := g.RateLimitStatus(); st.Remaining != 1 || st.Used != 1 || st.Paused {
		t.Fatalf("after 304 poll: status = %+v, want remaining=1 still", st)
	}

	// Poll 2: spends last quota point (remaining -> 0) and proactively pauses.
	if _, _, err := g.Run(ctx, (*Cache)(nil).Next(), Ref{Owner: "acme", Repo: "app", Number: 2}); err != nil {
		t.Fatal(err)
	}
	if st := g.RateLimitStatus(); !st.Paused || st.Remaining != 0 || st.Used != 2 || !st.Until.Equal(now.Add(time.Hour)) {
		t.Fatalf("after spending last point: status = %+v", st)
	}

	// Concurrent polls during pause all fail fast with RateLimitError without sending HTTP requests or spamming transitions.
	reqBefore := srv.Requests("")
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, _, err := g.Run(ctx, (*Cache)(nil).Next(), Ref{Owner: "acme", Repo: "app", Number: 3})
			var rl *RateLimitError
			if !errors.As(err, &rl) {
				t.Errorf("poll during pause: err = %v, want RateLimitError", err)
			}
		}()
	}
	wg.Wait()
	if srv.Requests("") != reqBefore {
		t.Fatalf("sent %d requests during pause, want 0", srv.Requests("")-reqBefore)
	}
	transMu.Lock()
	pausedCount := len(transitions)
	transMu.Unlock()
	if pausedCount != 1 || !transitions[0].Paused {
		t.Fatalf("transitions during pause = %+v, want exactly 1 paused transition", transitions)
	}

	// Advance past reset: next poll succeeds and emits exactly 1 resumed transition.
	advance(time.Hour)
	if st := g.RateLimitStatus(); st.Paused {
		t.Fatalf("after reset elapsed: status still paused: %+v", st)
	}
	if _, _, err := g.Run(ctx, (*Cache)(nil).Next(), Ref{Owner: "acme", Repo: "app", Number: 3}); err != nil {
		t.Fatalf("poll after reset: %v", err)
	}
	if st := g.RateLimitStatus(); st.Paused || st.Remaining != 1 || st.Used != 1 {
		t.Fatalf("after recovery poll: status = %+v", st)
	}
	transMu.Lock()
	gotTransitions := append([]RateLimitStatus(nil), transitions...)
	transMu.Unlock()
	if len(gotTransitions) != 2 || !gotTransitions[0].Paused || gotTransitions[1].Paused {
		t.Fatalf("transitions = %+v, want [paused, resumed]", gotTransitions)
	}
}

func TestQuotaObserveHeadersConcurrentMonotonic(t *testing.T) {
	var q quota
	now := time.Date(2026, 12, 27, 9, 0, 0, 0, time.UTC)
	reset := now.Add(time.Hour)
	var wg sync.WaitGroup
	for rem := 100; rem >= 1; rem-- {
		wg.Add(1)
		go func(rem int) {
			defer wg.Done()
			h := http.Header{}
			h.Set("X-RateLimit-Limit", "5000")
			h.Set("X-RateLimit-Remaining", strconv.Itoa(rem))
			h.Set("X-RateLimit-Used", strconv.Itoa(5000-rem))
			h.Set("X-RateLimit-Reset", strconv.FormatInt(reset.Unix(), 10))
			q.observe(h, now)
			_ = q.status(now)
		}(rem)
	}
	wg.Wait()
	st := q.status(now)
	if !st.Observed || st.Limit != 5000 || st.Remaining != 1 || st.Used != 4999 || !st.ResetAt.Equal(reset) {
		t.Fatalf("concurrent observe result = %+v, want remaining=1 used=4999", st)
	}
}

func TestGitHubSharesQuotaWithHTTPJSON(t *testing.T) {
	now := time.Date(2026, 12, 27, 9, 0, 0, 0, time.UTC)
	srv := fakegithub.New()
	defer srv.Close()
	srv.Limit(1, time.Hour, func() time.Time { return now })
	srv.SetIssue("acme/app#5", func(i *fakegithub.Issue) { i.State = "open" })

	g := &GitHub{
		BaseURL: srv.URL,
		Fetcher: NewFetcher(func() time.Time { return now }),
		Token:   &Token{token: "shared-tok"},
	}

	sameHdr := http.Header{"Authorization": {"Bearer shared-tok"}}
	otherHdr := http.Header{"Authorization": {"Bearer other-tok"}}
	noAuthHdr := http.Header{}

	issueURL := srv.URL + "/repos/acme/app/issues/5"
	if !g.SharesQuota(ctx, issueURL, sameHdr) {
		t.Fatal("expected same-origin + same-token request to share quota")
	}
	if !g.SharesQuota(ctx, issueURL, http.Header{"Authorization": {"token shared-tok"}}) {
		t.Fatal("expected legacy 'token <tok>' header with same token to share quota")
	}
	if g.SharesQuota(ctx, issueURL, otherHdr) {
		t.Fatal("different token must not share quota")
	}
	if g.SharesQuota(ctx, issueURL, noAuthHdr) {
		t.Fatal("unauthenticated request must not share authenticated quota")
	}
	if g.SharesQuota(ctx, "https://other.example.com/repos/acme/app/issues/5", sameHdr) {
		t.Fatal("different origin must not share quota")
	}

	// Poll via GitHub.PollJSON: spends the 1 quota point and pauses GitHub quota.
	c := (*Cache)(nil).Next()
	obs, changed, err := g.PollJSON(ctx, c, issueURL, sameHdr, map[string]string{"state": "state"})
	if err != nil || !changed || obs["state"] != "open" {
		t.Fatalf("PollJSON first poll: obs=%v changed=%v err=%v", obs, changed, err)
	}
	c.Seal()
	if st := g.RateLimitStatus(); !st.Paused || st.Remaining != 0 {
		t.Fatalf("shared quota not paused after PollJSON spent last point: %+v", st)
	}

	// Subsequent GitHub.Issue poll sees the shared pause immediately with 0 HTTP requests.
	reqBefore := srv.Requests("")
	if _, _, err := g.Issue(ctx, (*Cache)(nil).Next(), Ref{Owner: "acme", Repo: "app", Number: 5}); !errors.As(err, new(*RateLimitError)) {
		t.Fatalf("Issue during shared pause: err = %v, want RateLimitError", err)
	}
	if srv.Requests("") != reqBefore {
		t.Fatalf("Issue sent %d requests while paused by shared http.json poll", srv.Requests("")-reqBefore)
	}

	// Advance past reset: second PollJSON sends If-None-Match and gets 304 with 0 quota spent.
	now = now.Add(time.Hour)
	c = c.Next()
	if _, changed, err := g.PollJSON(ctx, c, issueURL, sameHdr, map[string]string{"state": "state"}); err != nil || changed {
		t.Fatalf("PollJSON 304 after reset: changed=%v err=%v", changed, err)
	}
	if st := g.RateLimitStatus(); st.Paused || st.Remaining != 1 || st.Used != 0 {
		t.Fatalf("after 304 PollJSON: status = %+v, want paused=false remaining=1 used=0", st)
	}
}
