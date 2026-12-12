package source

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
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

func TestRouteAuth(t *testing.T) {
	t.Setenv("HOOK_SECRET", "k")
	body := []byte(`{"a":1}`)
	cases := []struct {
		auth Auth
		good http.Header
		bad  []http.Header
	}{
		{Auth{Type: "hmac-sha256", Header: "X-Sig", Prefix: "sha256=", SecretEnv: "HOOK_SECRET"},
			http.Header{"X-Sig": {sign("k", string(body))}}, []http.Header{{"X-Sig": {sign("wrong", string(body))}}, {}}},
		{Auth{Type: "bearer", SecretEnv: "HOOK_SECRET"},
			http.Header{"Authorization": {"Bearer k"}}, []http.Header{{"Authorization": {"Bearer kk"}}, {"Authorization": {"k"}}}},
		{Auth{Type: "header", Header: "X-Token", SecretEnv: "HOOK_SECRET"},
			http.Header{"X-Token": {"k"}}, []http.Header{{}}},
	}
	check := func(r *Route, h http.Header) error {
		if err := r.Authorize(h); err != nil {
			return err
		}
		return r.Verify(h, body)
	}
	for _, c := range cases {
		r, err := NewRoute(RouteSpec{Auth: c.auth, Subject: "x", Fields: map[string]string{"a": "a"}})
		if err != nil {
			t.Fatal(err)
		}
		if err := check(r, c.good); err != nil {
			t.Errorf("%s: good request rejected: %v", c.auth.Type, err)
		}
		for _, bad := range c.bad {
			if err := check(r, bad); !errors.Is(err, ErrUnauthorized) {
				t.Errorf("%s: bad request %v accepted", c.auth.Type, bad)
			}
		}
	}
	if _, err := NewRoute(RouteSpec{Auth: Auth{Type: "bearer", SecretEnv: "UNSET_SECRET_ENV"}, Subject: "x", Fields: map[string]string{"a": "a"}}); err == nil {
		t.Fatal("route with an empty secret was accepted")
	}
}

func TestRouteItemsAndDeliveryID(t *testing.T) {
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
	var doc any
	_ = transition.Decode([]byte(`{"alerts":[
		{"status":"firing","labels":{"alertname":"CPU","instance":"a","severity":"page"}},
		{"status":"firing","labels":{"alertname":"Disk","instance":"b","severity":"info"}}]}`), &doc)
	items, err := r.Items(doc)
	if err != nil || len(items) != 1 || items[0].Subject != "CPU:a" || items[0].Observation["status"] != "firing" {
		t.Fatalf("items = %+v, err %v", items, err)
	}
	_ = transition.Decode([]byte(`{"alerts":[{"status":"firing","labels":{"severity":"page"}}]}`), &doc)
	if _, err := r.Items(doc); err == nil {
		t.Fatal("a subject template over missing keys was accepted")
	}

	if id := r.DeliveryID(http.Header{"X-Delivery": {"d-1"}}, doc); id != "header:d-1" {
		t.Fatalf("delivery id = %q", id)
	}
	if id := r.DeliveryID(http.Header{}, doc); id != "" {
		t.Fatalf("a delivery without an id got %q: content is not an occurrence", id)
	}

	byField, err := NewRoute(RouteSpec{Auth: Auth{Type: "none"}, DeliveryField: "event.id", Subject: "x", Fields: map[string]string{"a": "a"}})
	if err != nil {
		t.Fatal(err)
	}
	_ = transition.Decode([]byte(`{"event":{"id":17}}`), &doc)
	if id := byField.DeliveryID(http.Header{"X-Delivery": {"forged"}}, doc); id != "field:17" {
		t.Fatalf("delivery id from the signed payload = %q", id)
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
	var tok Token
	if got := tok.Get(ctx); got != "" {
		t.Fatalf("token = %q", got)
	}
	t.Setenv("GITHUB_TOKEN", "late")
	if got := tok.Get(ctx); got != "" {
		t.Fatal("a miss was retried at once, so every poll would run gh")
	}
	tok.retryAt = time.Now().Add(-time.Second)
	if got := tok.Get(ctx); got != "late" {
		t.Fatalf("after the retry delay: token = %q, want the token set after the first miss", got)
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
