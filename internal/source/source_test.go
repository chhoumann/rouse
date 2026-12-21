package source

import (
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
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/chhoumann/rouse/internal/fakegithub"
	"github.com/chhoumann/rouse/internal/transition"
)

var ctx = context.Background()

func fetcher() *Fetcher { return NewFetcher(10*time.Second, time.Now) }

func TestPollJSONHonorsETagAndLastModified(t *testing.T) {
	var hits, conditional atomic.Int32
	body := `{"build":{"status":"running","url":"x"}}`
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		if r.Header.Get("Authorization") != "Bearer s3cret" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		if r.Header.Get("If-None-Match") == `"v1"` && r.Header.Get("If-Modified-Since") == "Wed, 21 Oct 2015 07:28:00 GMT" {
			conditional.Add(1)
			w.WriteHeader(http.StatusNotModified)
			return
		}
		w.Header().Set("ETag", `"v1"`)
		w.Header().Set("Last-Modified", "Wed, 21 Oct 2015 07:28:00 GMT")
		w.Write([]byte(body))
	}))
	defer srv.Close()

	var cache Cache
	h := http.Header{"Authorization": {"Bearer s3cret"}}
	fields := map[string]string{"status": "build.status", "missing": "build.nope"}
	obs, changed, err := PollJSON(ctx, fetcher(), &cache, srv.URL, h, fields)
	if err != nil || !changed {
		t.Fatalf("first poll: changed=%v err=%v", changed, err)
	}
	if want := (transition.Observation{"status": "running", "missing": nil}); !reflect.DeepEqual(obs, want) {
		t.Fatalf("obs = %v, want %v", obs, want)
	}
	obs, changed, err = PollJSON(ctx, fetcher(), &cache, srv.URL, h, fields)
	if err != nil || changed || obs != nil || conditional.Load() != 1 {
		t.Fatalf("second poll: changed=%v obs=%v err=%v conditional=%d", changed, obs, err, conditional.Load())
	}
}

func TestRateLimitIsReported(t *testing.T) {
	reset := time.Now().Add(time.Hour).Truncate(time.Second)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-RateLimit-Remaining", "0")
		w.Header().Set("X-RateLimit-Reset", strconv.FormatInt(reset.Unix(), 10))
		w.WriteHeader(http.StatusForbidden)
	}))
	defer srv.Close()
	_, _, err := PollJSON(ctx, fetcher(), &Cache{}, srv.URL, nil, map[string]string{"a": "a"})
	var rl *RateLimitError
	if !errors.As(err, &rl) || !rl.Until.Equal(reset) {
		t.Fatalf("err = %v, want rate limit until %v", err, reset)
	}
}

func githubFor(srv *fakegithub.Server) *GitHub {
	return &GitHub{BaseURL: srv.URL, Fetcher: fetcher(), Token: &Token{token: "test"}}
}

func canon(t *testing.T, v any) string {
	t.Helper()
	fp, err := transition.Fingerprint(v)
	if err != nil {
		t.Fatal(err)
	}
	return fp
}

func checksState(obs transition.Observation) string {
	checks, _ := obs["checks"].(map[string]any)
	return ChecksState(checks)
}

func TestGitHubPRProjection(t *testing.T) {
	srv := fakegithub.New()
	defer srv.Close()
	srv.SetPR("acme/app#7", func(p *fakegithub.PR) {
		p.HeadSHA = "abc"
		p.CheckRuns = []fakegithub.Check{{Name: "lint", Status: "completed", Conclusion: "success"}, {Name: "test", Status: "in_progress"}}
		p.WorkflowRuns = []fakegithub.Check{{Name: "CI", Status: "completed", Conclusion: "action_required"}}
		p.Reviews = []fakegithub.Comment{
			{ID: 1, User: "bob", State: "APPROVED"},
			{ID: 2, User: "bob", State: "COMMENTED", Body: "one more thing"},
			{ID: 3, User: "eve", State: "COMMENTED"},
		}
		p.Comments = []fakegithub.Comment{{ID: 10, User: "alice", Body: "hi"}}
	})
	g, cache := githubFor(srv), &Cache{}
	r, _ := ParseRef("acme/app#7")

	obs, changed, err := g.PR(ctx, cache, r)
	if err != nil || !changed {
		t.Fatalf("first poll: changed=%v err=%v", changed, err)
	}
	want := map[string]any{
		"state":           "open",
		"head_sha":        "abc",
		"mergeable_state": "clean",
		"checks":          map[string]any{"lint": "success", "test": "pending", "workflow:CI": "action_required"},
		"reviews":         map[string]any{"bob": "APPROVED"},
	}
	for k, v := range want {
		if canon(t, obs[k]) != canon(t, v) {
			t.Errorf("%s = %v, want %v", k, obs[k], v)
		}
	}
	if got := checksState(obs); got != "action_required" {
		t.Errorf("checks roll up to %s, want action_required", got)
	}
	if got := len(obs["comments"].([]any)); got != 2 {
		t.Errorf("comments = %v, want the issue comment and bob's review body", obs["comments"])
	}

	before := srv.NotModified()
	if _, changed, err = g.PR(ctx, cache, r); err != nil || changed {
		t.Fatalf("unchanged poll: changed=%v err=%v", changed, err)
	}
	if srv.NotModified() == before {
		t.Fatal("unchanged poll sent no conditional requests")
	}

	srv.SetPR("acme/app#7", func(p *fakegithub.PR) { p.MergeableState = "dirty"; p.State = "closed"; p.Merged = false })
	if obs, _, _ = g.PR(ctx, cache, r); obs["mergeable_state"] != "dirty" || obs["state"] != "closed" {
		t.Fatalf("after conflict: %v %v", obs["mergeable_state"], obs["state"])
	}
}

func TestGitHubPagesPastAFullPage(t *testing.T) {
	srv := fakegithub.New()
	defer srv.Close()
	var list []fakegithub.Comment
	for i := range perPage {
		list = append(list, fakegithub.Comment{ID: int64(i), User: "u", Body: "c"})
	}
	srv.SetPR("acme/app#1", func(p *fakegithub.PR) { p.HeadSHA = "s"; p.Comments = list })
	g, cache := githubFor(srv), &Cache{}
	r, _ := ParseRef("acme/app#1")
	if _, _, err := g.PR(ctx, cache, r); err != nil {
		t.Fatal(err)
	}
	srv.SetPR("acme/app#1", func(p *fakegithub.PR) {
		p.Comments = append(p.Comments, fakegithub.Comment{ID: 999, User: "u", Body: "new"})
	})
	obs, changed, err := g.PR(ctx, cache, r)
	if err != nil || !changed || len(obs["comments"].([]any)) != perPage+1 {
		t.Fatalf("changed=%v err=%v comments=%d, want %d", changed, err, len(obs["comments"].([]any)), perPage+1)
	}
}

func TestGitHubIssueAndRun(t *testing.T) {
	srv := fakegithub.New()
	defer srv.Close()
	srv.SetIssue("acme/app#3", func(i *fakegithub.Issue) { i.Labels = []string{"bug", "a11y"}; i.Assignees = []string{"zed"} })
	srv.SetRun("acme/app#42", func(r *fakegithub.Run) { r.Status = "in_progress"; r.HeadSHA = "abc" })
	srv.SetRun("acme/app#43", func(r *fakegithub.Run) { r.Status = "action_required"; r.HeadSHA = "abc" })
	g := githubFor(srv)

	issue, _ := ParseRef("acme/app#3")
	obs, _, err := g.Issue(ctx, &Cache{}, issue)
	if err != nil || transition.String(obs["labels"]) != `["a11y","bug"]` || obs["state"] != "open" {
		t.Fatalf("issue = %v, err %v", obs, err)
	}
	run, _ := ParseRef("acme/app#42")
	obs, _, err = g.Run(ctx, &Cache{}, run)
	if err != nil || obs["status"] != "pending" || obs["conclusion"] != "" {
		t.Fatalf("run = %v, err %v", obs, err)
	}
	gated, _ := ParseRef("acme/app#43")
	if obs, _, _ = g.Run(ctx, &Cache{}, gated); obs["status"] != "action_required" {
		t.Fatalf("a run awaiting approval reads %v, want action_required as in PR checks", obs["status"])
	}
}

func TestParseRef(t *testing.T) {
	if r, err := ParseRef("chhoumann/rouse#12"); err != nil || r.String() != "chhoumann/rouse#12" {
		t.Fatalf("got %v %v", r, err)
	}
	for _, bad := range []string{"rouse#1", "a/b#x", "a/b", "a/b#1 "} {
		if _, err := ParseRef(bad); err == nil {
			t.Errorf("ParseRef(%q) accepted", bad)
		}
	}
}

func sign(secret, body string) string {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(body))
	return "sha256=" + hex.EncodeToString(mac.Sum(nil))
}

type failReader struct{ read bool }

func (f *failReader) Read([]byte) (int, error) {
	f.read = true
	return 0, errors.New("body should not be read")
}

func TestRouteParseRequestAuth(t *testing.T) {
	t.Setenv("HOOK_SECRET", "k")
	body := `{"a":1}`
	cases := []struct {
		auth Auth
		good http.Header
		bad  []http.Header
	}{
		{Auth{Type: "hmac-sha256", Header: "X-Sig", Prefix: "sha256=", SecretEnv: "HOOK_SECRET"},
			http.Header{"X-Sig": {sign("k", body)}}, []http.Header{{"X-Sig": {sign("wrong", body)}}, {}}},
		{Auth{Type: "bearer", SecretEnv: "HOOK_SECRET"},
			http.Header{"Authorization": {"Bearer k"}}, []http.Header{{"Authorization": {"Bearer kk"}}, {"Authorization": {"k"}}}},
		{Auth{Type: "header", Header: "X-Token", SecretEnv: "HOOK_SECRET"},
			http.Header{"X-Token": {"k"}}, []http.Header{{}}},
	}
	parse := func(r *Route, h http.Header, body io.Reader) (Delivery, error) {
		req := httptest.NewRequest(http.MethodPost, "/hooks/x", body)
		req.Header = h.Clone()
		return r.ParseRequest(httptest.NewRecorder(), req)
	}
	for _, c := range cases {
		r, err := NewRoute(RouteSpec{Auth: c.auth, Subject: "x", Fields: map[string]string{"a": "a"}})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := parse(r, c.good, strings.NewReader(body)); err != nil {
			t.Errorf("%s: good request rejected: %v", c.auth.Type, err)
		}
		for _, bad := range c.bad {
			fr := &failReader{}
			var reader io.Reader = strings.NewReader(body)
			if c.auth.Type == "bearer" || c.auth.Type == "header" {
				reader = fr
			}
			if _, err := parse(r, bad, reader); !errors.Is(err, ErrUnauthorized) {
				t.Errorf("%s: bad request %v got err %v, want ErrUnauthorized", c.auth.Type, bad, err)
			}
			if fr.read {
				t.Errorf("%s: header auth read the body before refusing", c.auth.Type)
			}
		}
	}
	if _, err := NewRoute(RouteSpec{Auth: Auth{Type: "bearer", SecretEnv: "UNSET_SECRET_ENV"}, Subject: "x", Fields: map[string]string{"a": "a"}}); err == nil {
		t.Fatal("route with an empty secret was accepted")
	}
	if _, err := NewRoute(RouteSpec{Auth: Auth{Type: "none"}, Subject: "x", Fields: map[string]string{"prev": "a"}}); err == nil || !strings.Contains(err.Error(), "prev") {
		t.Fatalf("route with reserved field prev: err = %v", err)
	}
}

func TestRouteParseRequestItemsAndDeliveryID(t *testing.T) {
	r, err := NewRoute(RouteSpec{
		Auth:           Auth{Type: "none"},
		DeliveryHeader: "X-Delivery",
		Items:          "alerts",
		Match:          transition.Match{"labels.severity": {In: []string{"page"}}},
		Subject:        "{{.labels.alertname}}:{{.labels.instance}}",
		Fields:         map[string]string{"status": "status"},
	})
	if err != nil {
		t.Fatal(err)
	}
	parse := func(rt *Route, h http.Header, body string) (Delivery, error) {
		req := httptest.NewRequest(http.MethodPost, "/hooks/x", strings.NewReader(body))
		req.Header = h.Clone()
		return rt.ParseRequest(httptest.NewRecorder(), req)
	}
	payload := `{"alerts":[
		{"status":"firing","labels":{"alertname":"CPU","instance":"a","severity":"page"}},
		{"status":"firing","labels":{"alertname":"Disk","instance":"b","severity":"info"}}]}`
	del, err := parse(r, http.Header{"X-Delivery": {"d-1"}}, payload)
	if err != nil || del.ID != "header:d-1" || len(del.Items) != 1 || del.Items[0].Subject != "CPU:a" || del.Items[0].Observation["status"] != "firing" {
		t.Fatalf("delivery = %+v, err %v", del, err)
	}
	if del, err := parse(r, http.Header{}, payload); err != nil || del.ID != "" {
		t.Fatalf("a delivery without an id got %q (err %v): content is not an occurrence", del.ID, err)
	}
	if _, err := parse(r, http.Header{}, `{not json`); !errors.Is(err, ErrBadPayload) {
		t.Fatalf("non-JSON payload: err = %v, want ErrBadPayload", err)
	}
	if _, err := parse(r, http.Header{}, `{"alerts":[{"status":"firing","labels":{"severity":"page"}}]}`); !errors.Is(err, ErrInvalidItems) {
		t.Fatalf("missing subject key: err = %v, want ErrInvalidItems", err)
	}

	byField, err := NewRoute(RouteSpec{Auth: Auth{Type: "none"}, DeliveryField: "event.id", Subject: "x", Fields: map[string]string{"a": "a"}})
	if err != nil {
		t.Fatal(err)
	}
	if del, err := parse(byField, http.Header{"X-Delivery": {"forged"}}, `{"event":{"id":17},"a":1}`); err != nil || del.ID != "field:17" {
		t.Fatalf("delivery id from the signed payload = %q (err %v)", del.ID, err)
	}
	if _, err := NewRoute(RouteSpec{Auth: Auth{Type: "none"}, DeliveryHeader: "X", DeliveryField: "id", Subject: "x", Fields: map[string]string{"a": "a"}}); err == nil {
		t.Fatal("a route with both delivery_header and delivery_field was accepted")
	}
}

func TestGitHubReadsEveryPageOfChecks(t *testing.T) {
	srv := fakegithub.New()
	defer srv.Close()
	r, _ := ParseRef("acme/app#7")
	passing := func(n int) []fakegithub.Check {
		var out []fakegithub.Check
		for i := range n {
			out = append(out, fakegithub.Check{Name: fmt.Sprintf("job-%d", i), Status: "completed", Conclusion: "success", WorkflowID: int64(i + 1), RunNumber: 1})
		}
		return out
	}
	for name, setup := range map[string]func(p *fakegithub.PR){
		"check runs": func(p *fakegithub.PR) {
			p.CheckRuns = append(passing(perPage), fakegithub.Check{Name: "required", Status: "completed", Conclusion: "failure"})
		},
		"statuses": func(p *fakegithub.PR) {
			for i := range perPage {
				p.Statuses = append(p.Statuses, fakegithub.Status{Context: fmt.Sprintf("ci/%d", i), State: "success"})
			}
			p.Statuses = append(p.Statuses, fakegithub.Status{Context: "ci/required", State: "failure"})
		},
		"workflow runs": func(p *fakegithub.PR) {
			p.WorkflowRuns = append(passing(perPage), fakegithub.Check{Name: "required", Status: "completed", Conclusion: "failure", WorkflowID: 999, RunNumber: 1})
		},
	} {
		srv.SetPR("acme/app#7", func(p *fakegithub.PR) {
			p.HeadSHA, p.CheckRuns, p.Statuses, p.WorkflowRuns = strings.ReplaceAll(name, " ", "-"), nil, nil, nil
			setup(p)
		})
		obs, _, err := githubFor(srv).PR(ctx, &Cache{}, r)
		if err != nil || checksState(obs) != "failure" {
			t.Errorf("%s: a failure on page 2 rolled up to %s (err %v)", name, checksState(obs), err)
		}
	}
}

func TestWorkflowReRunReplacesTheFailedRun(t *testing.T) {
	srv := fakegithub.New()
	defer srv.Close()
	srv.SetPR("acme/app#7", func(p *fakegithub.PR) {
		p.HeadSHA = "abc"
		p.WorkflowRuns = []fakegithub.Check{
			{Name: "CI", Status: "completed", Conclusion: "success", WorkflowID: 1, RunNumber: 8, RunAttempt: 2},
			{Name: "CI", Status: "completed", Conclusion: "failure", WorkflowID: 1, RunNumber: 7},
			{Name: "CI", Status: "completed", Conclusion: "failure", WorkflowID: 1, RunNumber: 8, RunAttempt: 1},
			{Name: "Lint", Status: "completed", Conclusion: "success", WorkflowID: 2, RunNumber: 3},
		}
	})
	r, _ := ParseRef("acme/app#7")
	obs, _, err := githubFor(srv).PR(ctx, &Cache{}, r)
	if err != nil || checksState(obs) != "success" {
		t.Fatalf("a passing re-run stayed red: checks %v (err %v)", obs["checks"], err)
	}
}

// A poll that fails part way through must leave the committed cache alone,
// or the next poll answers 304 for the change it never reported.
func TestFailedPollLeavesTheCacheAlone(t *testing.T) {
	srv := fakegithub.New()
	defer srv.Close()
	srv.SetPR("acme/app#7", func(p *fakegithub.PR) { p.HeadSHA = "abc" })
	g := githubFor(srv)
	r, _ := ParseRef("acme/app#7")

	committed := (*Cache)(nil).Next()
	if _, _, err := g.PR(ctx, committed, r); err != nil {
		t.Fatal(err)
	}
	committed.Seal()

	srv.SetPR("acme/app#7", func(p *fakegithub.PR) {
		p.CheckRuns = []fakegithub.Check{{Name: "test", Status: "completed", Conclusion: "failure"}}
	})
	srv.Fail("/comments")
	if _, _, err := g.PR(ctx, committed.Next(), r); err == nil {
		t.Fatal("poll with a failing comments request succeeded")
	}
	srv.Fail("")
	obs, changed, err := g.PR(ctx, committed.Next(), r)
	if err != nil || !changed || checksState(obs) != "failure" {
		t.Fatalf("after a failed poll: changed=%v checks %v err=%v, want the failure reported", changed, obs["checks"], err)
	}
}

func TestCacheKeepsOnlyWhatThePollVisited(t *testing.T) {
	srv := fakegithub.New()
	defer srv.Close()
	srv.SetPR("acme/app#7", func(p *fakegithub.PR) { p.HeadSHA = "old" })
	g, r := githubFor(srv), Ref{Owner: "acme", Repo: "app", Number: 7}
	c := (*Cache)(nil).Next()
	g.PR(ctx, c, r)
	c.Seal()
	srv.SetPR("acme/app#7", func(p *fakegithub.PR) { p.HeadSHA = "new" })
	next := c.Next()
	g.PR(ctx, next, r)
	next.Seal()
	for url := range next.entries {
		if strings.Contains(url, "old") {
			t.Fatalf("cache kept %s after the head moved on", url)
		}
	}
	if len(next.entries) != len(c.entries) {
		t.Fatalf("cache holds %d entries, want %d", len(next.entries), len(c.entries))
	}
}

func TestGitHubRateLimitPausesEveryWatch(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusForbidden)
		w.Write([]byte(`{"message":"You have exceeded a secondary rate limit. Please wait a few minutes before you try again."}`))
	}))
	defer srv.Close()
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	g := &GitHub{BaseURL: srv.URL, Fetcher: NewFetcher(time.Second, func() time.Time { return now }), Token: &Token{token: "t"}}

	_, _, err := g.PR(ctx, &Cache{}, Ref{Owner: "a", Repo: "b", Number: 1})
	var rl *RateLimitError
	if !errors.As(err, &rl) || !rl.Until.Equal(now.Add(time.Minute)) {
		t.Fatalf("secondary limit without Retry-After: err = %v, want a pause of one minute", err)
	}
	_, _, err = g.Issue(ctx, &Cache{}, Ref{Owner: "a", Repo: "b", Number: 2})
	if !errors.As(err, &rl) || hits.Load() != 1 {
		t.Fatalf("another watch kept calling GitHub during the pause: %d requests, err %v", hits.Load(), err)
	}
	now = now.Add(time.Minute)
	g.PR(ctx, &Cache{}, Ref{Owner: "a", Repo: "b", Number: 1})
	if _, _, err = g.PR(ctx, &Cache{}, Ref{Owner: "a", Repo: "b", Number: 1}); !errors.As(err, &rl) || !rl.Until.Equal(now.Add(2*time.Minute)) {
		t.Fatalf("a repeated secondary limit: err = %v, want the pause to double", err)
	}
}

func TestTokenRetriesAMiss(t *testing.T) {
	t.Setenv("PATH", t.TempDir())
	t.Setenv("GITHUB_TOKEN", "")
	t.Setenv("GH_TOKEN", "")
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	tok := Token{Now: func() time.Time { return now }}
	if got := tok.Get(ctx); got != "" {
		t.Fatalf("token = %q", got)
	}
	t.Setenv("GITHUB_TOKEN", "late")
	if got := tok.Get(ctx); got != "" {
		t.Fatal("a miss was retried at once, so every poll would run gh")
	}
	now = now.Add(tokenRetry)
	if got := tok.Get(ctx); got != "late" {
		t.Fatalf("after the retry delay: token = %q, want the token set after the first miss", got)
	}
}

func TestTokenCancelDoesNotBackoff(t *testing.T) {
	t.Setenv("PATH", t.TempDir())
	t.Setenv("GITHUB_TOKEN", "")
	t.Setenv("GH_TOKEN", "")
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	tok := Token{Now: func() time.Time { return now }}
	cctx, cancel := context.WithCancel(ctx)
	cancel()
	if got := tok.Get(cctx); got != "" {
		t.Fatalf("token = %q", got)
	}
	t.Setenv("GITHUB_TOKEN", "recovered")
	if got := tok.Get(ctx); got != "recovered" {
		t.Fatalf("after a cancelled miss: token = %q, want immediate retry without backoff", got)
	}
}

func TestPollRefusesRedirectsToAnotherOrigin(t *testing.T) {
	var leaked atomic.Int32
	other := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		leaked.Add(1)
		w.Write([]byte(`{"a":1}`))
	}))
	defer other.Close()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/moved" {
			http.Redirect(w, r, "/here", http.StatusFound)
			return
		}
		if r.URL.Path == "/here" {
			w.Write([]byte(`{"a":2}`))
			return
		}
		http.Redirect(w, r, other.URL, http.StatusTemporaryRedirect)
	}))
	defer srv.Close()
	h := http.Header{"X-Token": {"s3cret"}}
	if _, _, err := PollJSON(ctx, fetcher(), &Cache{}, srv.URL+"/away", h, map[string]string{"a": "a"}); err == nil || leaked.Load() != 0 {
		t.Fatalf("cross-origin redirect followed: err %v, %d requests reached the other origin", err, leaked.Load())
	}
	if obs, _, err := PollJSON(ctx, fetcher(), &Cache{}, srv.URL+"/moved", h, map[string]string{"a": "a"}); err != nil || transition.String(obs["a"]) != "2" {
		t.Fatalf("same-origin redirect: %v %v", obs, err)
	}
}

func TestPollErrorsHideCredentials(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		fmt.Fprintf(w, "bad auth %s, key %s for http://%s%s", r.Header.Get("Authorization"), r.Header.Get("X-Api-Key"), r.Host, r.URL)
	}))
	defer srv.Close()
	h := http.Header{"Authorization": {"Bearer t0ken-abc"}, "X-Api-Key": {"k3y-xyz"}}
	_, _, err := PollJSON(ctx, fetcher(), &Cache{}, srv.URL+"/x?sig=s1gnature", h, map[string]string{"a": "a"})
	if err == nil {
		t.Fatal("500 accepted")
	}
	for _, secret := range []string{"t0ken-abc", "k3y-xyz", "s1gnature"} {
		if strings.Contains(err.Error(), secret) {
			t.Errorf("error %q quotes the credential %q", err, secret)
		}
	}
}

func TestParseRepo(t *testing.T) {
	if r, err := ParseRepo("chhoumann/rouse"); err != nil || r.String() != "chhoumann/rouse" {
		t.Fatalf("got %v %v", r, err)
	}
	for _, bad := range []string{"rouse", "a/b#1", "a/b/c", "a/", "/b", "../x", "a/..", "a/.", "a/b ", ""} {
		if _, err := ParseRepo(bad); err == nil {
			t.Errorf("ParseRepo(%q) accepted", bad)
		}
	}
	for _, bad := range []string{"a/b#0", "../b#1", "a/..#1"} {
		if _, err := ParseRef(bad); err == nil {
			t.Errorf("ParseRef(%q) accepted", bad)
		}
	}
}

func TestGitHubRepoProjection(t *testing.T) {
	srv := fakegithub.New()
	defer srv.Close()
	srv.SetRepo("acme/app", func(r *fakegithub.Repo) {
		r.DefaultBranch = "trunk"
		r.Runs = []fakegithub.Check{
			{Name: "CI", Status: "completed", Conclusion: "failure", WorkflowID: 1, RunNumber: 1},
			{Name: "CI", Status: "completed", Conclusion: "success", WorkflowID: 1, RunNumber: 2},
			{Name: "CI", Status: "completed", Conclusion: "failure", WorkflowID: 1, RunNumber: 3, HeadBranch: "feature"},
			{Name: "CI", Status: "completed", Conclusion: "failure", WorkflowID: 1, RunNumber: 4, Event: "pull_request", HeadBranch: "trunk"},
			{Name: "Lint", Status: "completed", Conclusion: "success", WorkflowID: 6, RunNumber: 1},
			{Name: "Lint", Status: "completed", Conclusion: "cancelled", WorkflowID: 6, RunNumber: 2},
			{Name: "Docs", Status: "completed", Conclusion: "success", WorkflowID: 7, RunNumber: 1},
			{Name: "Docs", Status: "completed", Conclusion: "skipped", WorkflowID: 7, RunNumber: 2},
			{Name: "Build", Status: "completed", Conclusion: "success", WorkflowID: 8, RunNumber: 1},
			{Name: "Build", Status: "in_progress", WorkflowID: 8, RunNumber: 2},
			{Name: "npm in / - Update #17", Status: "completed", Conclusion: "failure", WorkflowID: 5, RunNumber: 1, Event: "dynamic"},
			{Name: "Nightly", Status: "completed", Conclusion: "success", WorkflowID: 2, RunNumber: 8, Event: "schedule"},
			{Name: "Nightly", Status: "completed", Conclusion: "failure", WorkflowID: 2, RunNumber: 9, RunAttempt: 1, Event: "schedule"},
			{Name: "Nightly", Status: "queued", WorkflowID: 2, RunNumber: 9, RunAttempt: 2, Event: "schedule"},
			{Name: "Deploy", Status: "completed", Conclusion: "success", WorkflowID: 4, RunNumber: 1},
			{Name: "Deploy", Status: "waiting", WorkflowID: 4, RunNumber: 2},
			{Name: "Approve", Status: "completed", Conclusion: "action_required", WorkflowID: 9, RunNumber: 1},
			{Name: "Release", Status: "completed", Conclusion: "failure", WorkflowID: 3, RunNumber: 5, Event: "release", HeadBranch: "v1.0.0"},
		}
	})
	srv.SetIssue("acme/app#1", func(i *fakegithub.Issue) {
		i.Title, i.User, i.Labels = "crash on start", "alice", []string{"bug", "a11y"}
		i.Comments = []fakegithub.Comment{{ID: 10, User: "bob", Body: "same here"}}
	})
	srv.SetIssue("acme/app#3", func(i *fakegithub.Issue) { i.Title, i.State = "old", "closed" })
	srv.SetPR("acme/app#2", func(p *fakegithub.PR) {
		p.Title, p.User, p.Draft, p.HeadSHA, p.Labels = "fix crash", "dependabot[bot]", true, "a1", []string{"deps"}
		p.Comments = []fakegithub.Comment{{ID: 11, User: "carol", Body: "lgtm?"}}
		p.ReviewComments = []fakegithub.Comment{{ID: 7, User: "dave", Body: "typo"}}
		p.Reviews = []fakegithub.Comment{
			{ID: 20, User: "dave", State: "COMMENTED"},
			{ID: 21, User: "erin", State: "APPROVED"},
			{ID: 22, User: "frank", State: "COMMENTED", Body: "nice"},
			{ID: 23, User: "gina", State: "PENDING", Body: "draft"},
		}
	})
	srv.SetPR("acme/app#4", func(p *fakegithub.PR) { p.Title, p.State, p.Merged = "shipped", "closed", true })
	g, cache := githubFor(srv), (*Cache)(nil).Next()
	r, _ := ParseRepo("acme/app")

	obs, cur, changed, err := g.Repo(ctx, cache, RepoCursor{}, r)
	if err != nil || !changed {
		t.Fatalf("first poll: changed=%v err=%v", changed, err)
	}
	cache.Seal()
	want := map[string]string{
		"issues": `{"#1":{"author":"alice","labels":["a11y","bug"],"title":"crash on start"}}`,
		"prs":    `{"#2":{"author":"dependabot[bot]","draft":true,"head_sha":"a1","labels":["deps"],"title":"fix crash"}}`,
		// A run in flight, waiting on a deployment's approval, cancelled,
		// skipped or re-run leaves its workflow unknown to the caller.
		"workflows": `{"workflow:Approve":"action_required","workflow:Build":"unknown","workflow:CI":"success","workflow:Deploy":"unknown",` +
			`"workflow:Docs":"unknown","workflow:Lint":"unknown","workflow:Nightly":"unknown","workflow:Release":"failure"}`,
		"comments": `[{"author":"carol","body":"lgtm?","created_at":"2023-11-14T22:13:31Z","id":11,"kind":"comment","number":2},` +
			`{"author":"bob","body":"same here","created_at":"2023-11-14T22:13:30Z","id":10,"kind":"comment","number":1},` +
			`{"author":"dave","body":"typo","created_at":"2023-11-14T22:13:27Z","id":7,"kind":"review_comment","number":2,"path":"main.go"}]`,
		"reviews": `[{"author":"erin","body":"","id":21,"pr":2,"state":"APPROVED","submitted_at":"2023-11-14T22:13:41Z"},` +
			`{"author":"frank","body":"nice","id":22,"pr":2,"state":"COMMENTED","submitted_at":"2023-11-14T22:13:42Z"}]`,
	}
	for field, w := range want {
		if got := transition.String(obs[field]); got != w {
			t.Errorf("%s = %s\nwant %s", field, got, w)
		}
	}

	requests, full := srv.Requests(""), srv.FullResponses()
	if _, _, changed, err = g.Repo(ctx, cache.Next(), cur, r); err != nil || changed {
		t.Fatalf("unchanged poll: changed=%v err=%v", changed, err)
	}
	if sent, bodies := srv.Requests("")-requests, srv.FullResponses()-full; sent == 0 || bodies != 0 {
		t.Fatalf("unchanged poll sent %d requests and got %d full responses, want every request answered 304", sent, bodies)
	}
}

// Reviews are read per pull request, so a poll reads them only for the 25
// most recently updated open pull requests, and none without any.
func TestRepoReadsReviewsOfTheMostRecentlyUpdatedPRs(t *testing.T) {
	srv := fakegithub.New()
	defer srv.Close()
	srv.SetRepo("acme/app", func(*fakegithub.Repo) {})
	g, r := githubFor(srv), Ref{Owner: "acme", Repo: "app"}
	if _, _, _, err := g.Repo(ctx, &Cache{}, RepoCursor{}, r); err != nil || srv.Requests("/reviews") != 0 {
		t.Fatalf("a repository without pull requests sent %d review requests (err %v)", srv.Requests("/reviews"), err)
	}
	for n := 1; n <= 30; n++ {
		srv.SetPR(fmt.Sprintf("acme/app#%d", n), func(p *fakegithub.PR) {
			p.HeadSHA = "s"
			p.Reviews = []fakegithub.Comment{{ID: int64(n), User: "rev", State: "APPROVED"}}
		})
	}
	srv.SetPR("acme/app#3", func(*fakegithub.PR) {})
	obs, _, _, err := g.Repo(ctx, &Cache{}, RepoCursor{}, r)
	if err != nil || srv.Requests("/reviews") != reviewedPRs {
		t.Fatalf("30 open pull requests: %d review requests, want %d (err %v)", srv.Requests("/reviews"), reviewedPRs, err)
	}
	var read []int64
	for _, rv := range obs["reviews"].([]any) {
		read = append(read, num(rv, "pr"))
	}
	slices.Sort(read)
	if got := fmt.Sprint(read); got != "[3 7 8 9 10 11 12 13 14 15 16 17 18 19 20 21 22 23 24 25 26 27 28 29 30]" {
		t.Fatalf("reviews read on %s, want #3, just updated, and #7 to #30", got)
	}
}

// A repository with Actions disabled answers 404 for its runs. It has no
// workflows, the poll still succeeds, and one 404 settles it.
func TestRepoWithActionsDisabledHasNoWorkflows(t *testing.T) {
	srv := fakegithub.New()
	defer srv.Close()
	srv.SetRepo("acme/app", func(r *fakegithub.Repo) { r.ActionsDisabled = true })
	srv.SetIssue("acme/app#1", func(i *fakegithub.Issue) { i.Title = "hi" })
	obs, _, changed, err := githubFor(srv).Repo(ctx, &Cache{}, RepoCursor{}, Ref{Owner: "acme", Repo: "app"})
	if err != nil || !changed || transition.String(obs["workflows"]) != "{}" || transition.String(obs["issues"]) == "{}" {
		t.Fatalf("Actions disabled: workflows %v, issues %v, changed=%v, err %v", obs["workflows"], obs["issues"], changed, err)
	}
	if n := srv.Requests("/actions/"); n != 1 {
		t.Fatalf("Actions disabled: a poll sent %d Actions requests, want 1", n)
	}
	if _, _, _, err := githubFor(srv).Repo(ctx, &Cache{}, RepoCursor{}, Ref{Owner: "acme", Repo: "gone"}); err == nil || !strings.Contains(err.Error(), "404") {
		t.Fatalf("a missing repository: err = %v, want its 404", err)
	}
}

// A poll reads comments back to the newest one the last poll read, so a
// burst longer than a page hides nothing. A first poll and a quiet one read
// one page.
func TestRepoReadsCommentsBackToTheLastPoll(t *testing.T) {
	srv := fakegithub.New()
	defer srv.Close()
	srv.SetRepo("acme/app", func(*fakegithub.Repo) {})
	bot := func(i *fakegithub.Issue, from int64) {
		for id := range int64(150) {
			i.Comments = append(i.Comments, fakegithub.Comment{ID: from + id, User: "ci-bot", Body: "retrying"})
		}
	}
	srv.SetIssue("acme/app#1", func(i *fakegithub.Issue) { bot(i, 1) })
	g, r := githubFor(srv), Ref{Owner: "acme", Repo: "app"}
	var cur RepoCursor
	poll := func(c *Cache) (transition.Observation, int) {
		t.Helper()
		before := srv.Requests("/issues/comments")
		obs, next, _, err := g.Repo(ctx, c, cur, r)
		if err != nil {
			t.Fatal(err)
		}
		cur = next
		c.Seal()
		return obs, srv.Requests("/issues/comments") - before
	}
	c := (*Cache)(nil).Next()
	if _, pages := poll(c); pages != 1 {
		t.Fatalf("a first poll read %d pages of comments, want 1", pages)
	}

	srv.SetIssue("acme/app#1", func(i *fakegithub.Issue) {
		i.Comments = append(i.Comments, fakegithub.Comment{ID: 1000, User: "carol", Body: "fails on main too"})
		bot(i, 1001)
	})
	c = c.Next()
	obs, pages := poll(c)
	if !strings.Contains(transition.String(obs["comments"]), "carol") || pages != 2 {
		t.Fatalf("after a burst of 150: read %d pages, comments hold carol's: %v; want 2 pages and carol's",
			pages, strings.Contains(transition.String(obs["comments"]), "carol"))
	}
	if _, pages = poll(c.Next()); pages != 1 {
		t.Fatalf("a quiet poll read %d pages of comments, want 1", pages)
	}
}

// A repository poll that fails part way must leave the committed cache
// alone, or the next poll answers 304 for the change it never reported.
func TestFailedRepoPollLeavesTheCacheAlone(t *testing.T) {
	srv := fakegithub.New()
	defer srv.Close()
	srv.SetRepo("acme/app", func(*fakegithub.Repo) {})
	g, r := githubFor(srv), Ref{Owner: "acme", Repo: "app"}
	committed := (*Cache)(nil).Next()
	cur, err := func() (RepoCursor, error) {
		_, c, _, err := g.Repo(ctx, committed, RepoCursor{}, r)
		return c, err
	}()
	if err != nil {
		t.Fatal(err)
	}
	committed.Seal()

	srv.SetIssue("acme/app#1", func(i *fakegithub.Issue) { i.Title = "new" })
	srv.Fail("/pulls/comments")
	if _, _, _, err := g.Repo(ctx, committed.Next(), cur, r); err == nil {
		t.Fatal("poll with a failing review comments request succeeded")
	}
	srv.Fail("")
	obs, _, changed, err := g.Repo(ctx, committed.Next(), cur, r)
	if err != nil || !changed || transition.String(obs["issues"]) != `{"#1":{"author":"","labels":[],"title":"new"}}` {
		t.Fatalf("after a failed poll: changed=%v issues %v err=%v, want the new issue", changed, obs["issues"], err)
	}
}

func TestGitHubPROnActionsDisabledRepo(t *testing.T) {
	srv := fakegithub.New()
	defer srv.Close()
	srv.SetRepo("acme/app", func(r *fakegithub.Repo) { r.ActionsDisabled = true })
	srv.SetPR("acme/app#7", func(p *fakegithub.PR) {
		p.HeadSHA = "abc"
		p.CheckRuns = []fakegithub.Check{{Name: "lint", Status: "completed", Conclusion: "success"}}
		p.Statuses = []fakegithub.Status{{Context: "ci/build", State: "success"}}
	})
	g, r := githubFor(srv), Ref{Owner: "acme", Repo: "app", Number: 7}
	c := (*Cache)(nil).Next()
	obs, changed, err := g.PR(ctx, c, r)
	if err != nil || !changed {
		t.Fatalf("first poll on Actions-disabled repo: changed=%v err=%v", changed, err)
	}
	if got := transition.String(obs["checks"]); got != `{"ci/build":"success","lint":"success"}` {
		t.Fatalf("checks = %s, want non-Actions checks intact", got)
	}
	c.Seal()

	if _, changed, err := g.PR(ctx, c.Next(), r); err != nil || changed {
		t.Fatalf("second poll on Actions-disabled repo: changed=%v err=%v, want changed=false", changed, err)
	}
}

func TestRepoWithActionsDisabledStabilizesAndDetectsTransition(t *testing.T) {
	srv := fakegithub.New()
	defer srv.Close()
	srv.SetRepo("acme/app", func(r *fakegithub.Repo) {
		r.Runs = []fakegithub.Check{{Name: "CI", Status: "completed", Conclusion: "success", WorkflowID: 1, RunNumber: 1}}
	})
	g, r := githubFor(srv), Ref{Owner: "acme", Repo: "app"}

	// First poll with Actions enabled.
	c := (*Cache)(nil).Next()
	_, cur, changed, err := g.Repo(ctx, c, RepoCursor{}, r)
	if err != nil || !changed {
		t.Fatalf("enabled poll: changed=%v err=%v", changed, err)
	}
	c.Seal()

	// Disable Actions -> transition must be fresh so workflows clear.
	srv.SetRepo("acme/app", func(r *fakegithub.Repo) { r.ActionsDisabled = true })
	c = c.Next()
	obs, cur, changed, err := g.Repo(ctx, c, cur, r)
	if err != nil || !changed || transition.String(obs["workflows"]) != "{}" {
		t.Fatalf("enabled->disabled poll: changed=%v workflows=%v err=%v", changed, obs["workflows"], err)
	}
	c.Seal()

	// Subsequent poll while still disabled must report changed=false.
	c = c.Next()
	if _, cur, changed, err = g.Repo(ctx, c, cur, r); err != nil || changed {
		t.Fatalf("steady disabled poll: changed=%v err=%v, want changed=false", changed, err)
	}
	c.Seal()

	// Non-404 errors (e.g. 502) on /actions/runs must fail the poll, not be swallowed.
	srv.Fail("/actions/runs")
	before := srv.Requests("/actions/runs")
	if _, _, _, err := g.Repo(ctx, c.Next(), cur, r); err == nil {
		t.Fatal("502 on /actions/runs succeeded")
	}
	if got := srv.Requests("/actions/runs") - before; got != 1 {
		t.Fatalf("502 on first /actions/runs sent %d requests, want 1 (should not proceed to releases)", got)
	}
}

func TestOptionalListPage2NotFoundFailsAndPreservesPage1Cache(t *testing.T) {
	page1Body := `{"workflow_runs":[` + strings.TrimSuffix(strings.Repeat(`{"id":1},`, perPage), ",") + `]}`
	page2Status := http.StatusNotFound
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Query().Get("page") {
		case "1":
			w.Header().Set("ETag", `"p1"`)
			w.Write([]byte(page1Body))
		case "2":
			if page2Status != http.StatusOK {
				w.WriteHeader(page2Status)
				w.Write([]byte("not found"))
				return
			}
			w.Write([]byte(`{"workflow_runs":[{"id":2}]}`))
		default:
			w.WriteHeader(http.StatusBadRequest)
		}
	}))
	defer srv.Close()

	g := &GitHub{BaseURL: srv.URL, Fetcher: fetcher(), Token: &Token{token: "t"}}
	u := srv.URL + "/repos/acme/app/actions/runs?head_sha=abc"

	c := (*Cache)(nil).Next()
	p := g.start(ctx, c)
	items := p.optionalList(u, "workflow_runs")
	var se *StatusError
	if !errors.As(p.err, &se) || se.Code != http.StatusNotFound {
		t.Fatalf("page 2 404: err = %v, want 404 StatusError", p.err)
	}
	if items != nil {
		t.Fatalf("page 2 404: items = %v, want nil", items)
	}
	p1, ok := c.load(pageURL(u, perPage, 1))
	if !ok || p1.notFound || p1.etag != `"p1"` {
		t.Fatalf("page 1 cache entry = %+v (ok=%v), want preserved ETag \"p1\" and notFound=false", p1, ok)
	}

	// When page 2 succeeds, both pages are returned.
	page2Status = http.StatusOK
	c2 := (*Cache)(nil).Next()
	p2 := g.start(ctx, c2)
	items = p2.optionalList(u, "workflow_runs")
	if p2.err != nil || len(items) != perPage+1 {
		t.Fatalf("two-page optionalList: len=%d err=%v, want %d and nil", len(items), p2.err, perPage+1)
	}
}

// Repo polls run independent endpoints and per-PR review fetches in parallel
// with bounded concurrency, achieving lower wall-clock latency while producing
// identical deterministic observations regardless of response completion order.
func TestRepoParallelFetchBoundedConcurrencyAndDeterminism(t *testing.T) {
	gh := fakegithub.New()
	defer gh.Close()
	gh.SetRepo("acme/app", func(*fakegithub.Repo) {})
	for n := 1; n <= 15; n++ {
		gh.SetPR(fmt.Sprintf("acme/app#%d", n), func(p *fakegithub.PR) {
			p.Title, p.User, p.HeadSHA = fmt.Sprintf("pr %d", n), "alice", "s"
			p.Reviews = []fakegithub.Comment{{ID: int64(n * 10), User: "rev", State: "APPROVED", Body: fmt.Sprintf("ok %d", n)}}
		})
	}

	var inFlight, maxInFlight atomic.Int32
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		cur := inFlight.Add(1)
		for {
			prev := maxInFlight.Load()
			if cur <= prev || maxInFlight.CompareAndSwap(prev, cur) {
				break
			}
		}
		defer inFlight.Add(-1)

		// Invert delays by PR number so later PRs finish before earlier ones,
		// proving output order does not depend on goroutine completion order.
		if strings.Contains(r.URL.Path, "/reviews") {
			parts := strings.Split(r.URL.Path, "/")
			if len(parts) >= 2 {
				n, _ := strconv.Atoi(parts[len(parts)-2])
				time.Sleep(time.Duration(25+(n%5)*10) * time.Millisecond)
			}
		}
		req, _ := http.NewRequestWithContext(r.Context(), r.Method, gh.URL+r.URL.RequestURI(), nil)
		for k, vs := range r.Header {
			req.Header[k] = vs
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		defer resp.Body.Close()
		for k, vs := range resp.Header {
			w.Header()[k] = vs
		}
		w.WriteHeader(resp.StatusCode)
		io.Copy(w, resp.Body)
	}))
	defer proxy.Close()

	g := &GitHub{BaseURL: proxy.URL, Fetcher: fetcher(), Token: &Token{token: "test"}}
	r := Ref{Owner: "acme", Repo: "app"}

	// First run: prove bounded concurrency (peak in [2, repoConcurrency]).
	c1 := (*Cache)(nil).Next()
	obs1, cur1, changed, err := g.Repo(ctx, c1, RepoCursor{}, r)
	if err != nil || !changed {
		t.Fatalf("first parallel poll: changed=%v err=%v", changed, err)
	}
	c1.Seal()

	peak := maxInFlight.Load()
	if peak < 2 || peak > repoConcurrency {
		t.Fatalf("peak in-flight requests = %d, want in [2, %d]", peak, repoConcurrency)
	}

	// Repeat cold polls and verify identical deterministic observation and cursor.
	wantObs := transition.String(obs1)
	wantCur, _ := json.Marshal(cur1)
	for i := range 3 {
		obs, cur, _, err := g.Repo(ctx, (*Cache)(nil).Next(), RepoCursor{}, r)
		if err != nil {
			t.Fatalf("repeat %d: %v", i, err)
		}
		if got := transition.String(obs); got != wantObs {
			t.Fatalf("repeat %d produced non-deterministic observation:\ngot:  %s\nwant: %s", i, got, wantObs)
		}
		gotCur, _ := json.Marshal(cur)
		if string(gotCur) != string(wantCur) {
			t.Fatalf("repeat %d produced non-deterministic cursor:\ngot:  %s\nwant: %s", i, gotCur, wantCur)
		}
	}

	// Warm 304 fast path with sealed cache still returns changed=false.
	if _, _, changed, err := g.Repo(ctx, c1.Next(), cur1, r); err != nil || changed {
		t.Fatalf("warm parallel poll: changed=%v err=%v, want changed=false", changed, err)
	}
}

// When one concurrent per-PR request hits a GitHub rate limit, sibling
// goroutines stop cleanly, remaining PRs are not fetched, the RateLimitError
// propagates (not context.Canceled), and concurrent hits share one strike.
func TestRepoParallelRateLimitShortCircuits(t *testing.T) {
	gh := fakegithub.New()
	defer gh.Close()
	gh.SetRepo("acme/app", func(*fakegithub.Repo) {})
	for n := 1; n <= 25; n++ {
		gh.SetPR(fmt.Sprintf("acme/app#%d", n), func(p *fakegithub.PR) {
			p.Title, p.User, p.HeadSHA = fmt.Sprintf("pr %d", n), "alice", "s"
		})
	}

	var reviewHits atomic.Int32
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.Contains(r.URL.Path, "/reviews") {
			hit := reviewHits.Add(1)
			if hit <= 2 {
				w.WriteHeader(http.StatusForbidden)
				w.Write([]byte(`{"message":"You have exceeded a secondary rate limit."}`))
				return
			}
			// Slow sibling request that should observe cancellation.
			select {
			case <-time.After(2 * time.Second):
			case <-r.Context().Done():
				return
			}
		}
		req, _ := http.NewRequestWithContext(r.Context(), r.Method, gh.URL+r.URL.RequestURI(), nil)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		defer resp.Body.Close()
		for k, vs := range resp.Header {
			w.Header()[k] = vs
		}
		w.WriteHeader(resp.StatusCode)
		io.Copy(w, resp.Body)
	}))
	defer proxy.Close()

	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	g := &GitHub{BaseURL: proxy.URL, Fetcher: NewFetcher(5*time.Second, func() time.Time { return now }), Token: &Token{token: "test"}}
	r := Ref{Owner: "acme", Repo: "app"}

	start := time.Now()
	_, _, _, err := g.Repo(ctx, (*Cache)(nil).Next(), RepoCursor{}, r)
	elapsed := time.Since(start)

	var rl *RateLimitError
	if !errors.As(err, &rl) {
		t.Fatalf("err = %v, want *RateLimitError", err)
	}
	// Concurrent secondary hits in one poll must count as 1 strike (1m), not 2+ strikes.
	if !rl.Until.Equal(now.Add(time.Minute)) {
		t.Fatalf("rate limit until = %v, want %v (single strike)", rl.Until, now.Add(time.Minute))
	}
	if got := reviewHits.Load(); got > repoConcurrency+2 {
		t.Fatalf("dispatched %d review requests after rate limit, expected short-circuiting well below 25", got)
	}
	if elapsed > time.Second {
		t.Fatalf("short-circuit took %v, siblings did not cancel promptly", elapsed)
	}
}

// RepoCursor stays lossless across a cold-cache restart even on a busy
// repository with many open PRs and multiple reviews per PR: quiet restarts
// emit zero stale reviews, while both edited review bodies and same-second new
// reviews are still detected and emitted.
func TestRepoCursorLosslessAcrossColdRestart(t *testing.T) {
	srv := fakegithub.New()
	defer srv.Close()
	srv.SetRepo("acme/app", func(*fakegithub.Repo) {})
	for n := 1; n <= 46; n++ {
		srv.SetPR(fmt.Sprintf("acme/app#%d", n), func(p *fakegithub.PR) {
			p.Title, p.User, p.HeadSHA = fmt.Sprintf("pr %d", n), "alice", "s"
			for r := 1; r <= 4; r++ {
				p.Reviews = append(p.Reviews, fakegithub.Comment{
					ID: int64(n*100 + r), User: "rev", State: "APPROVED", Body: "looks good", At: int64(n*100 + r),
				})
			}
		})
	}
	g, r := githubFor(srv), Ref{Owner: "acme", Repo: "app"}

	_, cur, _, err := g.Repo(ctx, (*Cache)(nil).Next(), RepoCursor{}, r)
	if err != nil {
		t.Fatal(err)
	}
	encoded, err := json.Marshal(cur)
	if err != nil {
		t.Fatal(err)
	}

	// Quiet cold-cache restart emits zero stale reviews.
	var restored RepoCursor
	if err := json.Unmarshal(encoded, &restored); err != nil {
		t.Fatal(err)
	}
	obs, cur, _, err := g.Repo(ctx, (*Cache)(nil).Next(), restored, r)
	if err != nil {
		t.Fatal(err)
	}
	if got := obs["reviews"].([]any); len(got) != 0 {
		t.Fatalf("quiet cold restart emitted %d stale reviews, want 0", len(got))
	}

	// Edit a review body on an in-window PR (#46) AND add a new review on #45
	// at the exact same timestamp as #45's newest existing review (4504).
	srv.SetPR("acme/app#46", func(p *fakegithub.PR) {
		p.Reviews[1].Body = "actually please fix the typo"
	})
	srv.SetPR("acme/app#45", func(p *fakegithub.PR) {
		p.Reviews = append(p.Reviews, fakegithub.Comment{
			ID: 99999, User: "carol", State: "CHANGES_REQUESTED", Body: "same-second review", At: 4504,
		})
	})

	encoded, _ = json.Marshal(cur)
	restored = RepoCursor{}
	if err := json.Unmarshal(encoded, &restored); err != nil {
		t.Fatal(err)
	}
	obs, _, _, err = g.Repo(ctx, (*Cache)(nil).Next(), restored, r)
	if err != nil {
		t.Fatal(err)
	}
	got := obs["reviews"].([]any)
	if len(got) != 2 {
		t.Fatalf("after edit + same-second review across cold restart: got %d reviews (%v), want 2", len(got), got)
	}
	byID := map[int64]string{}
	for _, rv := range got {
		byID[num(rv, "id")] = str(rv, "body")
	}
	if byID[4602] != "actually please fix the typo" {
		t.Errorf("edited review 4602 missing or wrong body: %v", byID)
	}
	if byID[99999] != "same-second review" {
		t.Errorf("same-second new review 99999 missing: %v", byID)
	}
}

// A cancelled context must always fail Repo with context.Canceled instead of
// returning an empty observation and Polled: true cursor with err == nil.
func TestRepoCancelledContextReturnsError(t *testing.T) {
	gh := fakegithub.New()
	defer gh.Close()
	gh.SetRepo("acme/app", func(*fakegithub.Repo) {})
	for n := 1; n <= 10; n++ {
		gh.SetPR(fmt.Sprintf("acme/app#%d", n), func(p *fakegithub.PR) {
			p.Title, p.User, p.HeadSHA = fmt.Sprintf("pr %d", n), "alice", "s"
		})
	}
	r := Ref{Owner: "acme", Repo: "app"}

	t.Run("pre-cancelled", func(t *testing.T) {
		cctx, cancel := context.WithCancel(ctx)
		cancel()
		obs, cur, changed, err := githubFor(gh).Repo(cctx, (*Cache)(nil).Next(), RepoCursor{}, r)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("err = %v, want context.Canceled", err)
		}
		if obs != nil || cur.Polled || changed {
			t.Fatalf("cancelled Repo returned obs=%v cur=%+v changed=%v, want zero values", obs, cur, changed)
		}
	})

	t.Run("cancelled mid-poll", func(t *testing.T) {
		cctx, cancel := context.WithCancel(ctx)
		defer cancel()
		var reviewHits atomic.Int32
		proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			if strings.Contains(req.URL.Path, "/reviews") && reviewHits.Add(1) == 1 {
				cancel()
			}
			fwd, _ := http.NewRequestWithContext(req.Context(), req.Method, gh.URL+req.URL.RequestURI(), nil)
			resp, err := http.DefaultClient.Do(fwd)
			if err != nil {
				w.WriteHeader(http.StatusBadGateway)
				return
			}
			defer resp.Body.Close()
			for k, vs := range resp.Header {
				w.Header()[k] = vs
			}
			w.WriteHeader(resp.StatusCode)
			io.Copy(w, resp.Body)
		}))
		defer proxy.Close()

		g := &GitHub{BaseURL: proxy.URL, Fetcher: fetcher(), Token: &Token{token: "test"}}
		obs, cur, changed, err := g.Repo(cctx, (*Cache)(nil).Next(), RepoCursor{}, r)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("err = %v, want context.Canceled", err)
		}
		if obs != nil || cur.Polled || changed {
			t.Fatalf("mid-poll cancelled Repo returned obs=%v cur=%+v changed=%v, want zero values", obs, cur, changed)
		}
	})
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestTransportErrorRedactsSecrets(t *testing.T) {
	sentinel := errors.New("boom")
	f := &Fetcher{
		Now: time.Now,
		Client: &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			return nil, fmt.Errorf("%w: failed auth %s for %s", sentinel, r.Header.Get("Authorization"), r.URL.String())
		})},
	}
	h := http.Header{"Authorization": {"Bearer secret-hdr-tok"}}
	_, _, err := f.Get(ctx, &Cache{}, "https://user:pass@example.com/api?token=secret-q", h)
	if err == nil {
		t.Fatal("expected transport error")
	}
	if !errors.Is(err, sentinel) {
		t.Fatalf("errors.Is(%v, sentinel) = false", err)
	}
	for _, secret := range []string{"secret-hdr-tok", "secret-q", "user:pass", "pass"} {
		if strings.Contains(err.Error(), secret) {
			t.Errorf("transport error %q leaked %q", err, secret)
		}
	}
}

func TestTokenResetIfAndRefresh(t *testing.T) {
	t.Setenv("PATH", t.TempDir())
	t.Setenv("GH_TOKEN", "")
	t.Setenv("GITHUB_TOKEN", "tok-1")
	tok := &Token{Now: time.Now}
	if got := tok.Get(ctx); got != "tok-1" {
		t.Fatalf("initial token = %q, want tok-1", got)
	}
	// Resetting with the same token still in env reports Refresh=false.
	tok.ResetIf("tok-1")
	if tok.Refresh(ctx) {
		t.Fatal("Refresh reported true when the resolved token did not change")
	}
	// Rotating env to a new token reports Refresh=true.
	tok.ResetIf("tok-1")
	t.Setenv("GITHUB_TOKEN", "tok-2")
	if !tok.Refresh(ctx) {
		t.Fatal("Refresh reported false after token rotated to tok-2")
	}
	// A stale ResetIf("tok-1") must not wipe tok-2.
	tok.ResetIf("tok-1")
	if got := tok.Get(ctx); got != "tok-2" {
		t.Fatalf("stale ResetIf wiped fresh token: got %q, want tok-2", got)
	}
}

// PR polls run the 6 independent post-head endpoints (checks, statuses,
// workflow runs, reviews, issue comments, review comments) in parallel with
// bounded concurrency while preserving deterministic observation output.
func TestPRParallelFetchBoundedConcurrencyAndDeterminism(t *testing.T) {
	gh := fakegithub.New()
	defer gh.Close()
	gh.SetPR("acme/app#7", func(p *fakegithub.PR) {
		p.HeadSHA = "abc"
		p.CheckRuns = []fakegithub.Check{{Name: "lint", Status: "completed", Conclusion: "success"}}
		p.Statuses = []fakegithub.Status{{Context: "ci/build", State: "success"}}
		p.WorkflowRuns = []fakegithub.Check{{Name: "CI", Status: "completed", Conclusion: "success", WorkflowID: 1, RunNumber: 1}}
		p.Reviews = []fakegithub.Comment{
			{ID: 1, User: "bob", State: "APPROVED", Body: "ship it"},
		}
		p.Comments = []fakegithub.Comment{{ID: 10, User: "alice", Body: "issue comment"}}
		p.ReviewComments = []fakegithub.Comment{{ID: 20, User: "carol", Body: "inline comment"}}
	})

	var inFlight, maxInFlight atomic.Int32
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		cur := inFlight.Add(1)
		for {
			prev := maxInFlight.Load()
			if cur <= prev || maxInFlight.CompareAndSwap(prev, cur) {
				break
			}
		}
		defer inFlight.Add(-1)

		// Stagger endpoints differently so later-declared fetches finish before
		// earlier ones, proving comment/check assembly stays deterministic.
		switch {
		case strings.Contains(r.URL.Path, "/check-runs"):
			time.Sleep(45 * time.Millisecond)
		case strings.Contains(r.URL.Path, "/status"):
			time.Sleep(35 * time.Millisecond)
		case strings.Contains(r.URL.Path, "/actions/runs"):
			time.Sleep(30 * time.Millisecond)
		case strings.Contains(r.URL.Path, "/reviews"):
			time.Sleep(25 * time.Millisecond)
		case strings.Contains(r.URL.Path, "/issues/"):
			time.Sleep(20 * time.Millisecond)
		case strings.Contains(r.URL.Path, "/pulls/7/comments"):
			time.Sleep(10 * time.Millisecond)
		}

		req, _ := http.NewRequestWithContext(r.Context(), r.Method, gh.URL+r.URL.RequestURI(), nil)
		for k, vs := range r.Header {
			req.Header[k] = vs
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		defer resp.Body.Close()
		for k, vs := range resp.Header {
			w.Header()[k] = vs
		}
		w.WriteHeader(resp.StatusCode)
		io.Copy(w, resp.Body)
	}))
	defer proxy.Close()

	g := &GitHub{BaseURL: proxy.URL, Fetcher: fetcher(), Token: &Token{token: "test"}}
	r := Ref{Owner: "acme", Repo: "app", Number: 7}

	c1 := (*Cache)(nil).Next()
	obs1, changed, err := g.PR(ctx, c1, r)
	if err != nil || !changed {
		t.Fatalf("first parallel PR poll: changed=%v err=%v", changed, err)
	}
	c1.Seal()

	peak := maxInFlight.Load()
	if peak < 2 || peak > repoConcurrency {
		t.Fatalf("PR poll peak in-flight requests = %d, want in [2, %d]", peak, repoConcurrency)
	}

	// Comments must stay in deterministic order: issue comments, review comments, review bodies.
	wantObs := transition.String(obs1)
	for i := range 3 {
		obs, _, err := g.PR(ctx, (*Cache)(nil).Next(), r)
		if err != nil {
			t.Fatalf("repeat %d: %v", i, err)
		}
		if got := transition.String(obs); got != wantObs {
			t.Fatalf("repeat %d produced non-deterministic PR observation:\ngot:  %s\nwant: %s", i, got, wantObs)
		}
	}

	// Warm 304 fast path with sealed cache returns changed=false.
	if _, changed, err := g.PR(ctx, c1.Next(), r); err != nil || changed {
		t.Fatalf("warm parallel PR poll: changed=%v err=%v, want changed=false", changed, err)
	}
}

func TestRepoCommentNumberAndAuthorPreservation(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		etag := `"` + r.URL.Path + `"`
		if r.Header.Get("If-None-Match") == etag {
			w.WriteHeader(http.StatusNotModified)
			return
		}
		w.Header().Set("ETag", etag)
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/repos/acme/app":
			w.Write([]byte(`{"default_branch":"main"}`))
		case "/repos/acme/app/actions/runs":
			w.Write([]byte(`{"workflow_runs":[]}`))
		case "/repos/acme/app/issues", "/repos/acme/app/pulls":
			w.Write([]byte(`[]`))
		case "/repos/acme/app/issues/comments":
			w.Write([]byte(`[
				{
					"id": 101,
					"body": "from html_url fallback",
					"created_at": "2026-12-20T10:03:00Z",
					"html_url": "https://github.com/acme/app/issues/2351#issuecomment-101",
					"user": {"login": "lai0602-real", "type": "User"}
				},
				{
					"id": 102,
					"body": "already suffixed bot",
					"created_at": "2026-12-20T10:02:00Z",
					"issue_url": "https://api.github.com/repos/acme/app/issues/2352",
					"user": {"login": "coderabbitai[bot]", "type": "Bot"}
				},
				{
					"id": 103,
					"body": "unsuffixed bot keeps raw login",
					"created_at": "2026-12-20T10:01:00Z",
					"issue_url": "https://api.github.com/repos/acme/app/issues/2353/",
					"user": {"login": "Copilot", "type": "Bot"}
				},
				{
					"id": 104,
					"body": "deleted user",
					"created_at": "2026-12-20T10:00:00Z",
					"issue_url": "https://api.github.com/repos/acme/app/issues/2354",
					"user": null
				},
				{
					"id": 105,
					"body": "bogus issue_url parent falls back to html_url",
					"created_at": "2026-12-20T09:59:00Z",
					"issue_url": "https://api.github.com/repos/acme/app/comments/99999",
					"html_url": "https://github.com/acme/app/issues/2355#issuecomment-105",
					"user": {"login": "alice", "type": "User"}
				}
			]`))
		case "/repos/acme/app/pulls/comments":
			w.Write([]byte(`[
				{
					"id": 201,
					"body": "review from html_url fallback",
					"path": "main.go",
					"created_at": "2026-12-20T10:04:00Z",
					"html_url": "https://github.com/acme/app/pull/2352#discussion_r201",
					"user": {"login": "coderabbitai[bot]", "type": "Bot"}
				}
			]`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	g := &GitHub{BaseURL: srv.URL, Fetcher: fetcher(), Token: &Token{token: "test"}}
	r := Ref{Owner: "acme", Repo: "app"}

	c := (*Cache)(nil).Next()
	obs, cur, changed, err := g.Repo(ctx, c, RepoCursor{}, r)
	if err != nil || !changed {
		t.Fatalf("first poll: changed=%v err=%v", changed, err)
	}
	c.Seal()

	want := `[{"author":"lai0602-real","body":"from html_url fallback","created_at":"2026-12-20T10:03:00Z","id":101,"kind":"comment","number":2351},` +
		`{"author":"coderabbitai[bot]","body":"already suffixed bot","created_at":"2026-12-20T10:02:00Z","id":102,"kind":"comment","number":2352},` +
		`{"author":"Copilot","body":"unsuffixed bot keeps raw login","created_at":"2026-12-20T10:01:00Z","id":103,"kind":"comment","number":2353},` +
		`{"author":"","body":"deleted user","created_at":"2026-12-20T10:00:00Z","id":104,"kind":"comment","number":2354},` +
		`{"author":"alice","body":"bogus issue_url parent falls back to html_url","created_at":"2026-12-20T09:59:00Z","id":105,"kind":"comment","number":2355},` +
		`{"author":"coderabbitai[bot]","body":"review from html_url fallback","created_at":"2026-12-20T10:04:00Z","id":201,"kind":"review_comment","number":2352,"path":"main.go"}]`
	if got := transition.String(obs["comments"]); got != want {
		t.Fatalf("comments = %s\nwant       %s", got, want)
	}

	// Verify no extra HTTP endpoints were added and warm poll hits 304 cleanly.
	firstHits := hits.Load()
	if _, _, changed, err := g.Repo(ctx, c.Next(), cur, r); err != nil || changed {
		t.Fatalf("second poll: changed=%v err=%v, want changed=false", changed, err)
	}
	if secondHits := hits.Load() - firstHits; secondHits != firstHits {
		t.Fatalf("second poll sent %d requests, first sent %d", secondHits, firstHits)
	}
}
