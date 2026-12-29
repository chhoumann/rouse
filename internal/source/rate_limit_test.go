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

func TestSharesQuotaRejectsBasicAuthAndNonCorePaths(t *testing.T) {
	t.Setenv("GITHUB_TOKEN", "")
	t.Setenv("GH_TOKEN", "")
	t.Setenv("PATH", t.TempDir())

	unauthGH := &GitHub{BaseURL: "https://api.github.com", Fetcher: fetcher(), Token: &Token{}}
	if !unauthGH.SharesQuota(ctx, "https://api.github.com/repos/acme/app/issues/1", http.Header{}) {
		t.Fatal("unauthenticated core REST request should share unauthenticated quota")
	}
	if unauthGH.SharesQuota(ctx, "https://api.github.com/repos/acme/app/issues/1", http.Header{"Authorization": {"Basic dXNlcjpwYXNz"}}) {
		t.Fatal("Basic auth must not share unauthenticated quota")
	}
	if unauthGH.SharesQuota(ctx, "https://api.github.com/repos/acme/app/issues/1", http.Header{"Authorization": {"Bearer a", "Bearer b"}}) {
		t.Fatal("duplicate Authorization headers must not share quota")
	}

	authGH := &GitHub{BaseURL: "https://api.github.com", Fetcher: fetcher(), Token: &Token{token: "tok"}}
	sameHdr := http.Header{"Authorization": {"Bearer tok"}}
	for _, nonCore := range []string{
		"https://api.github.com/search/issues?q=bug",
		"https://api.github.com/search/code?q=foo",
		"https://api.github.com/graphql",
		"https://api.github.com/Search/repositories?q=x",
	} {
		if authGH.SharesQuota(ctx, nonCore, sameHdr) {
			t.Errorf("non-core URL %s must not share core quota", nonCore)
		}
	}
	if !authGH.SharesQuota(ctx, "https://api.github.com/repos/acme/app/commits/main", sameHdr) {
		t.Fatal("core REST URL with matching bearer token should share quota")
	}

	// A non-core 403/429 rate-limit response (e.g. X-RateLimit-Resource: search)
	// must never pause the shared core quota.
	var q quota
	now := time.Date(2026, 12, 27, 9, 0, 0, 0, time.UTC)
	reset := now.Add(time.Minute)
	searchHdr := http.Header{}
	searchHdr.Set("X-RateLimit-Resource", "search")
	searchHdr.Set("X-RateLimit-Limit", "30")
	searchHdr.Set("X-RateLimit-Remaining", "0")
	searchHdr.Set("X-RateLimit-Reset", strconv.FormatInt(reset.Unix(), 10))
	_, _, changed := q.limit(&RateLimitError{Until: reset, Header: searchHdr}, now)
	if changed || q.status(now).Paused {
		t.Fatalf("non-core search rate limit paused core quota: changed=%v status=%+v", changed, q.status(now))
	}
}

func TestQuotaClearsStaleUsedAcrossResetWindow(t *testing.T) {
	var q quota
	now := time.Date(2026, 12, 27, 9, 0, 0, 0, time.UTC)
	reset1 := now.Add(time.Hour)
	reset2 := now.Add(2 * time.Hour)

	h1 := http.Header{}
	h1.Set("X-RateLimit-Limit", "5000")
	h1.Set("X-RateLimit-Remaining", "100")
	h1.Set("X-RateLimit-Used", "4900")
	h1.Set("X-RateLimit-Reset", strconv.FormatInt(reset1.Unix(), 10))
	q.observe(h1, now)
	if st := q.status(now); st.Used != 4900 || st.Remaining != 100 {
		t.Fatalf("window 1 status = %+v, want used=4900 remaining=100", st)
	}

	// Next window omits X-RateLimit-Used and X-RateLimit-Limit: must not carry stale 4900.
	h2 := http.Header{}
	h2.Set("X-RateLimit-Remaining", "4999")
	h2.Set("X-RateLimit-Reset", strconv.FormatInt(reset2.Unix(), 10))
	q.observe(h2, reset1.Add(time.Second))
	if st := q.status(reset1.Add(time.Second)); st.HasUsed || st.Used != 0 || st.Limit != 0 || st.Remaining != 4999 {
		t.Fatalf("window 2 carried stale used/limit: status = %+v, want HasUsed=false Limit=0 Remaining=4999", st)
	}
}

func TestGitHubObservesRateLimitHeadersOnStatusError(t *testing.T) {
	now := time.Date(2026, 12, 27, 9, 0, 0, 0, time.UTC)
	reset := now.Add(time.Hour)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-RateLimit-Limit", "5000")
		w.Header().Set("X-RateLimit-Remaining", "4998")
		w.Header().Set("X-RateLimit-Used", "2")
		w.Header().Set("X-RateLimit-Reset", strconv.FormatInt(reset.Unix(), 10))
		http.NotFound(w, r)
	}))
	defer srv.Close()

	g := &GitHub{BaseURL: srv.URL, Fetcher: NewFetcher(func() time.Time { return now }), Token: &Token{token: "t"}}
	if _, _, err := g.Run(ctx, (*Cache)(nil).Next(), Ref{Owner: "acme", Repo: "app", Number: 999}); err == nil {
		t.Fatal("404 succeeded")
	}
	st := g.RateLimitStatus()
	if !st.Observed || st.Limit != 5000 || st.Remaining != 4998 || st.Used != 2 || !st.ResetAt.Equal(reset) {
		t.Fatalf("404 StatusError did not update rate-limit status: %+v", st)
	}
}

// GitHub counts some core endpoints in separate hourly windows. The exhausted
// one is what pauses polling, whichever response arrives first, and the other
// one is what is left once it resets.
func TestQuotaReportsTheExhaustedOfTwoCoreWindows(t *testing.T) {
	now := time.Date(2026, 12, 27, 17, 8, 1, 0, time.UTC)
	spentReset := time.Date(2026, 12, 27, 17, 30, 18, 0, time.UTC)
	healthyReset := time.Date(2026, 12, 27, 17, 51, 29, 0, time.UTC)
	header := func(remaining int, reset time.Time) http.Header {
		h := http.Header{}
		h.Set("X-RateLimit-Resource", "core")
		h.Set("X-RateLimit-Limit", "5000")
		h.Set("X-RateLimit-Remaining", strconv.Itoa(remaining))
		h.Set("X-RateLimit-Used", strconv.Itoa(5000-remaining))
		h.Set("X-RateLimit-Reset", strconv.FormatInt(reset.Unix(), 10))
		return h
	}
	for _, order := range []string{"healthy first", "exhausted first"} {
		t.Run(order, func(t *testing.T) {
			var q quota
			if order == "healthy first" {
				q.observe(header(4693, healthyReset), now)
			}
			_, announced, changed := q.limit(&RateLimitError{Until: spentReset, Header: header(0, spentReset)}, now)
			if order == "exhausted first" {
				q.observe(header(4693, healthyReset), now)
			}
			if !changed {
				t.Fatal("the refusal announced no pause")
			}
			for name, st := range map[string]RateLimitStatus{"announced": announced, "current": q.status(now)} {
				if !st.Paused || !st.Until.Equal(spentReset) || st.Limit != 5000 || st.Remaining != 0 || st.Used != 5000 || !st.ResetAt.Equal(spentReset) {
					t.Errorf("%s status = %+v, want the exhausted window until %v", name, st, spentReset)
				}
			}

			// An older response of the healthy window does not raise its count.
			q.observe(header(4700, healthyReset), now)
			if st := q.status(spentReset); st.Paused || st.Remaining != 4693 || st.Used != 307 || !st.ResetAt.Equal(healthyReset) {
				t.Errorf("status once the exhausted window reset = %+v, want the healthy one", st)
			}
			// A late response of the exhausted window does not bring it back.
			q.observe(header(0, spentReset), spentReset)
			if st := q.status(spentReset); st.Paused || st.Remaining != 4693 {
				t.Errorf("status after a late response = %+v, want the healthy window", st)
			}
			if st := q.status(healthyReset); st.Observed || !st.ResetAt.IsZero() {
				t.Errorf("status once both windows reset = %+v, want no window", st)
			}
		})
	}
}

// A response may omit the limit and used headers. What another response of the
// same window said about them still holds, whichever arrives first.
func TestQuotaMergesSparseHeadersOfOneWindow(t *testing.T) {
	now := time.Date(2026, 12, 27, 9, 0, 0, 0, time.UTC)
	reset := now.Add(time.Hour)
	header := func(remaining, limit, used string) http.Header {
		h := http.Header{}
		h.Set("X-RateLimit-Reset", strconv.FormatInt(reset.Unix(), 10))
		h.Set("X-RateLimit-Remaining", remaining)
		if limit != "" {
			h.Set("X-RateLimit-Limit", limit)
		}
		if used != "" {
			h.Set("X-RateLimit-Used", used)
		}
		return h
	}
	for name, tc := range map[string]struct {
		responses       []http.Header
		remaining, used int
	}{
		"same remaining, sparse first": {[]http.Header{header("42", "", ""), header("42", "5000", "4958")}, 42, 4958},
		"same remaining, full first":   {[]http.Header{header("42", "5000", "4958"), header("42", "", "")}, 42, 4958},
		"decreasing, sparse first":     {[]http.Header{header("42", "", ""), header("41", "5000", "4959")}, 41, 4959},
		"decreasing, full first":       {[]http.Header{header("42", "5000", "4958"), header("41", "", "")}, 41, 4959},
		"older full response last":     {[]http.Header{header("41", "", ""), header("42", "5000", "4958")}, 41, 4959},
		"spent, older full last":       {[]http.Header{header("0", "", ""), header("42", "5000", "4958")}, 0, 5000},
		"used never sent":              {[]http.Header{header("41", "", ""), header("42", "5000", "")}, 41, 4959},
	} {
		t.Run(name, func(t *testing.T) {
			var q quota
			for _, h := range tc.responses {
				q.observe(h, now)
			}
			if st := q.status(now); st.Remaining != tc.remaining || st.Limit != 5000 || !st.HasUsed || st.Used != tc.used {
				t.Errorf("status = %+v, want remaining=%d limit=5000 used=%d", st, tc.remaining, tc.used)
			}
		})
	}
}
