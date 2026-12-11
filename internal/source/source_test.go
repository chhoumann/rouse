package source

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/chhoumann/rouse/internal/fakegithub"
	"github.com/chhoumann/rouse/internal/transition"
)

var ctx = context.Background()

func fetcher() *Fetcher { return &Fetcher{Client: http.DefaultClient, Now: time.Now} }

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
	return &GitHub{BaseURL: srv.URL, Fetcher: fetcher(), Token: &Token{resolved: true}}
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
		"checks_state":    "action_required",
		"reviews":         map[string]any{"bob": "APPROVED", "eve": "COMMENTED"},
	}
	for k, v := range want {
		if transition.Fingerprint(obs[k]) != transition.Fingerprint(v) {
			t.Errorf("%s = %v, want %v", k, obs[k], v)
		}
	}
	if got := len(obs["comments"].([]any)); got != 2 {
		t.Errorf("comments = %v, want the issue comment and bob's review body", obs["comments"])
	}

	// Nothing changed upstream: every request is a 304 and there is no work.
	before := srv.NotModified()
	if _, changed, err = g.PR(ctx, cache, r); err != nil || changed {
		t.Fatalf("unchanged poll: changed=%v err=%v", changed, err)
	}
	if srv.NotModified() == before {
		t.Fatal("unchanged poll sent no conditional requests")
	}

	// GitHub recomputing mergeability says "unknown"; keep the last known value.
	srv.SetPR("acme/app#7", func(p *fakegithub.PR) { p.MergeableState = "unknown" })
	obs, _, err = g.PR(ctx, cache, r)
	if err != nil || obs["mergeable_state"] != "clean" {
		t.Fatalf("mergeable_state during recompute = %v (err %v), want clean", obs["mergeable_state"], err)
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
	// The 101st comment lands on page 2; page 1 answers 304.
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
		bad  http.Header
	}{
		{Auth{Type: "hmac-sha256", Header: "X-Sig", Prefix: "sha256=", SecretEnv: "HOOK_SECRET"},
			http.Header{"X-Sig": {sign("k", string(body))}}, http.Header{"X-Sig": {sign("wrong", string(body))}}},
		{Auth{Type: "bearer", SecretEnv: "HOOK_SECRET"},
			http.Header{"Authorization": {"Bearer k"}}, http.Header{"Authorization": {"Bearer kk"}}},
		{Auth{Type: "header", Header: "X-Token", SecretEnv: "HOOK_SECRET"},
			http.Header{"X-Token": {"k"}}, http.Header{}},
	}
	for _, c := range cases {
		r, err := NewRoute(RouteSpec{Auth: c.auth, Subject: "x", Fields: map[string]string{"a": "a"}})
		if err != nil {
			t.Fatal(err)
		}
		if err := r.Verify(c.good, body); err != nil {
			t.Errorf("%s: good request rejected: %v", c.auth.Type, err)
		}
		if err := r.Verify(c.bad, body); !errors.Is(err, ErrUnauthorized) {
			t.Errorf("%s: bad request accepted", c.auth.Type)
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

	if id := r.DeliveryID(http.Header{"X-Delivery": {"d-1"}}, []byte("x")); id != "header:d-1" {
		t.Fatalf("delivery id = %q", id)
	}
	if r.DeliveryID(http.Header{}, []byte("x")) == r.DeliveryID(http.Header{}, []byte("y")) {
		t.Fatal("different payloads share a payload-hash delivery id")
	}
}
