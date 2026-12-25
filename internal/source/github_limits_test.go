package source

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/chhoumann/rouse/internal/fakegithub"
	"github.com/chhoumann/rouse/internal/transition"
)

var acmeApp = Ref{Owner: "acme", Repo: "app"}

// repoPoller polls acme/app as the daemon does: each poll starts from the cache
// and the cursor, read back from JSON, that the last one left.
type repoPoller struct {
	t     *testing.T
	g     *GitHub
	cache *Cache
	cur   RepoCursor
	keeps func([]any) bool
}

func (rp *repoPoller) poll() (obs transition.Observation, changed bool) {
	rp.t.Helper()
	next := rp.cache.Next()
	obs, cur, changed, err := rp.g.Repo(ctx, next, rp.cur, acmeApp, rp.keeps)
	if err != nil {
		rp.t.Fatal(err)
	}
	next.Seal()
	raw, err := json.Marshal(cur)
	if err != nil {
		rp.t.Fatal(err)
	}
	rp.cache, rp.cur = next, RepoCursor{}
	if err := json.Unmarshal(raw, &rp.cur); err != nil {
		rp.t.Fatal(err)
	}
	return obs, changed
}

// ids are the IDs of the items of an observed list, in order.
func ids(v any) string {
	var out []string
	for _, item := range v.([]any) {
		out = append(out, transition.String(at(item, "id")))
	}
	return strings.Join(out, " ")
}

// Reviews on every open pull request are read, however many there are, and
// those of one that did not change are not read again.
func TestRepoReadsReviewsOfEveryChangedPR(t *testing.T) {
	srv := fakegithub.New()
	defer srv.Close()
	srv.SetRepo("acme/app", func(*fakegithub.Repo) {})
	for n := 1; n <= 135; n++ { // The pull requests span two pages.
		srv.SetPR(fmt.Sprintf("acme/app#%d", n), func(p *fakegithub.PR) {
			p.HeadSHA, p.Reviews = "s", []fakegithub.Comment{{ID: int64(n), User: "rev", State: "APPROVED"}}
		})
	}
	rp := &repoPoller{t: t, g: githubFor(srv)}
	obs, _ := rp.poll()
	if got := len(obs["reviews"].([]any)); got != 135 {
		t.Fatalf("a first poll read %d reviews, want one on each of 135 pull requests", got)
	}

	before := srv.Requests("/reviews")
	if _, changed := rp.poll(); changed || srv.Requests("/reviews") != before {
		t.Fatalf("a quiet poll: changed=%v, sent %d review requests, want none", changed, srv.Requests("/reviews")-before)
	}

	rp.cache = nil // as after a restart
	if obs, _ := rp.poll(); ids(obs["reviews"]) != "" || srv.Requests("/reviews") != before {
		t.Fatalf("a quiet poll with a cold cache sent %d review requests, want none", srv.Requests("/reviews")-before)
	}

	// The ten least recently updated.
	for n := 1; n <= 10; n++ {
		srv.SetPR(fmt.Sprintf("acme/app#%d", n), func(p *fakegithub.PR) {
			p.Reviews = append(p.Reviews, fakegithub.Comment{ID: int64(1000 + n), User: "rev", State: "CHANGES_REQUESTED"})
		})
	}
	obs, _ = rp.poll()
	if got, want := ids(obs["reviews"]), "1010 1009 1008 1007 1006 1005 1004 1003 1002 1001"; got != want {
		t.Errorf("reviews = %s, want %s", got, want)
	}
	if sent := srv.Requests("/reviews") - before; sent != 10 {
		t.Errorf("ten changed pull requests took %d review requests, want 10", sent)
	}
}

// GitHub dates updates to the second, so a review can land after a poll read
// the pull request, in the same second. The poll after it must still look.
func TestRepoReadsReviewsAgainWithinTheSecondOfAnUpdate(t *testing.T) {
	date := "Fri, 25 Dec 2026 12:00:00 GMT"
	reviews := `[]`
	var reads int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Date", date)
		switch r.URL.Path {
		case "/repos/acme/app":
			w.Write([]byte(`{"default_branch":"main"}`))
		case "/repos/acme/app/actions/runs":
			w.Write([]byte(`{"workflow_runs":[]}`))
		case "/repos/acme/app/pulls":
			w.Write([]byte(`[{"number":1,"updated_at":"2026-12-25T12:00:00Z"}]`))
		case "/repos/acme/app/pulls/1/reviews":
			reads++
			w.Write([]byte(reviews))
		default:
			w.Write([]byte(`[]`))
		}
	}))
	defer srv.Close()
	rp := &repoPoller{t: t, g: &GitHub{BaseURL: srv.URL, Fetcher: fetcher(), Token: &Token{token: "t"}}}
	rp.poll()
	reviews = `[{"id":7,"user":{"login":"bob"},"state":"APPROVED","body":"","submitted_at":"2026-12-25T12:00:00Z"}]`
	date = "Fri, 25 Dec 2026 12:01:00 GMT"
	if obs, _ := rp.poll(); ids(obs["reviews"]) != "7" {
		t.Fatalf("reviews = %v, want the one from the second the last poll read", obs["reviews"])
	}
	if rp.poll(); reads != 2 {
		t.Fatalf("read the reviews %d times, want 2: that second has passed", reads)
	}
}

// Cursors through v0.5 hold the first 8 bytes of a review's identity in
// base64. v0.5.0 wrote this one.
func TestRepoKnowsReviewsByTheirLegacyIdentity(t *testing.T) {
	srv := fakegithub.New()
	defer srv.Close()
	srv.SetRepo("acme/app", func(*fakegithub.Repo) {})
	srv.SetPR("acme/app#36", func(p *fakegithub.PR) {
		p.HeadSHA, p.Reviews = "s", []fakegithub.Comment{{ID: 360, User: "bob", State: "APPROVED", Body: "ship <it>"}}
	})
	rp := &repoPoller{t: t, g: githubFor(srv)}
	if err := json.Unmarshal([]byte(`{"polled":true,"window_reviews":{"36":["tYmTaBRA7bU"]}}`), &rp.cur); err != nil {
		t.Fatal(err)
	}
	if obs, _ := rp.poll(); ids(obs["reviews"]) != "" {
		t.Fatalf("a review the legacy cursor knows came back as new: %v", obs["reviews"])
	}
	if got := rp.cur.WindowReviews[36]; len(got) != 1 || len(got[0]) != 64 {
		t.Fatalf("identities = %v, want one full SHA-256", got)
	}
	srv.SetPR("acme/app#36", func(p *fakegithub.PR) { p.Reviews[0].Body = "hold on" })
	if obs, _ := rp.poll(); ids(obs["reviews"]) != "360" {
		t.Fatalf("reviews = %v, want the edited one", obs["reviews"])
	}
}

func run(name string, id, number int64, conclusion string) fakegithub.Check {
	return fakegithub.Check{Name: name, Status: "completed", Conclusion: conclusion, WorkflowID: id, RunNumber: number}
}

// A workflow whose newest run is pages back reads as that run, and a poll
// reads no page past the one that settles the last workflow.
func TestRepoReadsWorkflowRunsUntilEveryWorkflowIsKnown(t *testing.T) {
	srv := fakegithub.New()
	defer srv.Close()
	srv.SetRepo("acme/app", func(r *fakegithub.Repo) {
		for n := range int64(200) {
			r.Runs = append(r.Runs, run("Old", 9, n+1, "success"))
		}
		r.WorkflowStates = map[int64]string{9: "deleted"}
		r.Runs = append(r.Runs, run("Build", 1, 1, "failure"))
		for n := range int64(230) {
			r.Runs = append(r.Runs, run("Sync", 2, n+1, "success"))
		}
	})
	rp := &repoPoller{t: t, g: githubFor(srv)}
	obs, _ := rp.poll()
	if got, want := transition.String(obs["workflows"]), `{"workflow:Build":"failure","workflow:Sync":"success"}`; got != want {
		t.Errorf("workflows = %s, want %s", got, want)
	}
	// Three pages of the default branch's five, and one of releases.
	if got := srv.Requests("/actions/runs"); got != 4 {
		t.Errorf("sent %d requests for runs, want 4", got)
	}
	if _, changed := rp.poll(); changed {
		t.Error("an unchanged poll over several pages reported a change")
	}

	// A workflow that never ran there exhausts the pages, and stays unknown.
	srv.SetRepo("acme/app", func(r *fakegithub.Repo) {
		pr := run("PR only", 3, 1, "failure")
		pr.HeadBranch, pr.Event = "feature", "pull_request"
		r.Runs = append(r.Runs, pr)
	})
	before := srv.Requests("/actions/runs")
	obs, _ = rp.poll()
	if got, want := transition.String(obs["workflows"]), `{"workflow:Build":"failure","workflow:PR only":"unknown","workflow:Sync":"success"}`; got != want {
		t.Errorf("workflows = %s, want %s", got, want)
	}
	if got := srv.Requests("/actions/runs") - before; got != 6 {
		t.Errorf("sent %d requests for runs, want all 5 pages and one of releases", got)
	}
}

// GitHub cuts workflow runs off at 1000. A poll never asks for the page after
// the last one, however full that is.
func TestRepoNeverReadsPastTheLastPageOfRuns(t *testing.T) {
	srv := fakegithub.New()
	defer srv.Close()
	srv.SetRepo("acme/app", func(r *fakegithub.Repo) {
		for n := range int64(200) {
			r.Runs = append(r.Runs, run("Sync", 2, n+1, "success"))
		}
		pr := run("PR only", 3, 1, "failure")
		pr.HeadBranch, pr.Event = "feature", "pull_request"
		r.Runs = append(r.Runs, pr)
	})
	rp := &repoPoller{t: t, g: githubFor(srv)}
	for _, poll := range []string{"cold", "all 304"} {
		before := srv.Requests("/actions/runs")
		rp.poll()
		if got := srv.Requests("/actions/runs") - before; got != 3 {
			t.Errorf("%s poll sent %d requests for runs, want both pages and one of releases", poll, got)
		}
	}
}

// keepsAllBut is a watch that ignores the comments of login.
func keepsAllBut(login string) func([]any) bool {
	return func(comments []any) bool {
		for _, c := range comments {
			if str(c, "author") != login {
				return true
			}
		}
		return false
	}
}

// When a watch ignores every comment on the first page, a first poll reads on
// to the ones it keeps, and later ones read back to the last poll.
func TestRepoCommentsPastPagesOfIgnoredOnes(t *testing.T) {
	srv := fakegithub.New()
	defer srv.Close()
	srv.SetRepo("acme/app", func(*fakegithub.Repo) {})
	next := int64(0)
	say := func(user string, count int) {
		srv.SetIssue("acme/app#1", func(i *fakegithub.Issue) {
			for range count {
				next++
				i.Comments = append(i.Comments, fakegithub.Comment{ID: next, User: user, Body: "x"})
			}
		})
	}
	kept := func(obs transition.Observation) string {
		var out []any
		for _, c := range obs["comments"].([]any) {
			if str(c, "author") != "bot" {
				out = append(out, c)
			}
		}
		return ids(append([]any{}, out...))
	}
	say("old", 150) // 1 to 150
	say("alice", 1) // 151
	say("bot", 250) // 152 to 401
	rp := &repoPoller{t: t, g: githubFor(srv), keeps: keepsAllBut("bot")}
	obs, _ := rp.poll()
	if got := kept(obs); !strings.HasPrefix(got, "151 150 ") {
		t.Fatalf("a first poll kept comments %.20q, want alice's 151 from page 3 on", got)
	}
	if got := srv.Requests("/issues/comments"); got != 3 {
		t.Fatalf("a first poll read %d pages of comments, want 3 of 5", got)
	}

	say("carol", 1)
	say("bot", 220)
	if obs, _ = rp.poll(); kept(obs) != fmt.Sprint(402) {
		t.Fatalf("kept comments = %q, want carol's 402 alone", kept(obs))
	}
	// A quiet poll has no news. The first one still trims the cursor to a page.
	if obs, _ := rp.poll(); len(obs["comments"].([]any)) != 0 {
		t.Fatalf("a quiet poll reported comments %s", ids(obs["comments"]))
	}
	if _, changed := rp.poll(); changed {
		t.Fatal("a second quiet poll reported a change")
	}
	// Deleted comments pull older ones back onto the page a poll reads.
	srv.SetIssue("acme/app#1", func(i *fakegithub.Issue) { i.Comments = i.Comments[:450] })
	if obs, _ = rp.poll(); len(obs["comments"].([]any)) != 0 {
		t.Fatalf("deleting comments made old ones news: %s", ids(obs["comments"]))
	}
}

// A review comment is dated when it was drafted, so one from a review just
// submitted can be older than comments the last poll read. It is still news.
func TestRepoReportsACommentDatedBeforeTheLastPoll(t *testing.T) {
	srv := fakegithub.New()
	defer srv.Close()
	srv.SetRepo("acme/app", func(*fakegithub.Repo) {})
	srv.SetPR("acme/app#1", func(p *fakegithub.PR) {
		p.HeadSHA, p.ReviewComments = "s", []fakegithub.Comment{{ID: 10, User: "bob", Body: "a"}, {ID: 20, User: "bob", Body: "b"}}
	})
	rp := &repoPoller{t: t, g: githubFor(srv)}
	rp.poll()
	srv.SetPR("acme/app#1", func(p *fakegithub.PR) {
		p.ReviewComments = append(p.ReviewComments, fakegithub.Comment{ID: 15, User: "carol", Body: "drafted earlier"})
	})
	if obs, _ := rp.poll(); ids(obs["comments"]) != "15" {
		t.Fatalf("comments = %v, want carol's 15", obs["comments"])
	}
}

// A comment drafted before 100 newer ones, and an edit that far back, are on no
// page of the repository's list that a poll reads.
func TestRepoReadsAPullRequestsCommentsPastTheNewestPage(t *testing.T) {
	srv := fakegithub.New()
	defer srv.Close()
	srv.SetRepo("acme/app", func(*fakegithub.Repo) {})
	srv.SetPR("acme/app#1", func(p *fakegithub.PR) {
		p.HeadSHA = "s"
		for id := int64(20); id <= 250; id++ {
			p.ReviewComments = append(p.ReviewComments, fakegithub.Comment{ID: id, User: "bob", Body: "nit"})
		}
	})
	rp := &repoPoller{t: t, g: githubFor(srv)}
	rp.poll()
	srv.SetPR("acme/app#1", func(p *fakegithub.PR) {
		p.ReviewComments = append(p.ReviewComments, fakegithub.Comment{ID: 15, User: "carol", Body: "drafted earlier"})
		p.Reviews = []fakegithub.Comment{{ID: 900, User: "carol", State: "COMMENTED"}}
	})
	if obs, _ := rp.poll(); ids(obs["comments"]) != "15" {
		t.Fatalf("comments = %s, want carol's 15", ids(obs["comments"]))
	}
	srv.SetPR("acme/app#1", func(p *fakegithub.PR) { p.ReviewComments[2].Body = "please rename" })
	obs, _ := rp.poll()
	if got := obs["comments"].([]any); ids(got) != "22" || str(got[0], "body") != "please rename" || num(got[0], "number") != 1 {
		t.Fatalf("comments = %v, want the edited 22 on #1", got)
	}
	// One on both lists is reported once, and none again.
	srv.SetPR("acme/app#1", func(p *fakegithub.PR) {
		p.ReviewComments = append(p.ReviewComments, fakegithub.Comment{ID: 901, User: "carol", Body: "new"})
	})
	if obs, _ := rp.poll(); ids(obs["comments"]) != "901" {
		t.Fatalf("comments = %s, want 901 once", ids(obs["comments"]))
	}
	if obs, _ := rp.poll(); ids(obs["comments"]) != "" {
		t.Fatalf("a quiet poll reported comments %s", ids(obs["comments"]))
	}
}

// A pull request reopened since the last poll brings no old comments.
func TestRepoReopenedPullRequestKeepsItsOldCommentsQuiet(t *testing.T) {
	srv := fakegithub.New()
	defer srv.Close()
	srv.SetRepo("acme/app", func(*fakegithub.Repo) {})
	srv.SetPR("acme/app#1", func(p *fakegithub.PR) {
		p.HeadSHA, p.State = "s", "closed"
		p.ReviewComments = []fakegithub.Comment{{ID: 10, User: "bob", Body: "a"}}
	})
	rp := &repoPoller{t: t, g: githubFor(srv)}
	rp.poll()
	srv.SetPR("acme/app#1", func(p *fakegithub.PR) { p.State = "open" })
	if obs, _ := rp.poll(); ids(obs["comments"]) != "" {
		t.Fatalf("comments = %s, want none", ids(obs["comments"]))
	}
}

// What a failed poll read is still news to the next one, though GitHub answers
// 304 for it.
func TestKeptResponsesStayFreshUntilReported(t *testing.T) {
	srv := fakegithub.New()
	defer srv.Close()
	srv.SetRepo("acme/app", func(r *fakegithub.Repo) { r.ActionsDisabled = true })
	srv.SetPR("acme/app#7", func(p *fakegithub.PR) { p.HeadSHA = "abc" })
	g, r := githubFor(srv), Ref{Owner: "acme", Repo: "app", Number: 7}
	c := (*Cache)(nil).Next()
	if _, _, err := g.PR(ctx, c, r); err != nil {
		t.Fatal(err)
	}
	c.Seal()
	srv.SetPR("acme/app#7", func(p *fakegithub.PR) { p.MergeableState = "dirty" })
	srv.Fail("/comments")
	failed := c.Next()
	if _, _, err := g.PR(ctx, failed, r); err == nil {
		t.Fatal("a poll with failing requests succeeded")
	}
	srv.Fail("")
	full := srv.FullResponses()
	c = failed.Keep().Next()
	obs, changed, err := g.PR(ctx, c, r)
	if err != nil || !changed || obs["mergeable_state"] != "dirty" {
		t.Fatalf("after a failed poll: changed=%v, mergeable_state %v, err %v; want the conflict", changed, obs["mergeable_state"], err)
	}
	if got := srv.FullResponses() - full; got != 0 {
		t.Errorf("the next poll read %d resources again, want none", got)
	}
	c.Seal()
	if _, changed, err := g.PR(ctx, c.Next(), r); err != nil || changed {
		t.Fatalf("once reported: changed=%v err=%v, want no change", changed, err)
	}
}

// A redirect is a request of its own to GitHub: it spends a point, without a
// second slot, and the wait for one does not count as the server's time.
func TestRedirectsSpendPoints(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var sent atomic.Int32
		g := &GitHub{BaseURL: "http://github.test", Token: &Token{token: "t"}, Fetcher: NewFetcher(time.Now), PointsPerMinute: 150}
		g.Fetcher.Client.Transport = roundTripFunc(func(r *http.Request) (*http.Response, error) {
			sent.Add(1)
			time.Sleep(time.Second)
			if err := r.Context().Err(); err != nil {
				return nil, err
			}
			rec := httptest.NewRecorder()
			if strings.HasPrefix(r.URL.Path, "/repos/") {
				http.Redirect(rec, r, "/moved"+r.URL.Path, http.StatusMovedPermanently)
			} else {
				rec.WriteString(`{"status":"queued"}`)
			}
			return rec.Result(), nil
		})
		tctx := WithRequestTimeout(ctx, 10*time.Second)
		var done atomic.Int32
		for n := range 100 { // As many as there are slots.
			go func() {
				if _, _, err := g.Run(tctx, &Cache{}, Ref{Owner: "a", Repo: "b", Number: int64(n + 1)}); err != nil {
					t.Error(err)
				}
				done.Add(1)
			}()
		}
		time.Sleep(59 * time.Second)
		if got := sent.Load(); got != 150 {
			t.Errorf("a minute sent %d requests, want the 150 allowed", got)
		}
		time.Sleep(10 * time.Second)
		synctest.Wait()
		if sent.Load() != 200 || done.Load() != 100 {
			t.Errorf("then %d requests in all and %d polls done, want 200 and 100", sent.Load(), done.Load())
		}
	})
}

func TestNextLink(t *testing.T) {
	base, _ := url.Parse("https://api.github.com/repos/a/b/issues?page=1")
	for link, want := range map[string]string{
		"": "",
		`<https://api.github.com/x?page=2>; rel="next", <https://api.github.com/x?page=9>; rel="last"`: "https://api.github.com/x?page=2",
		`<https://api.github.com/x?page=1>; rel="prev", <https://api.github.com/x?page=3>; rel="next"`: "https://api.github.com/x?page=3",
		`<https://api.github.com/x?page=1>; rel="prev"`:                                                "",
		`</x?page=2>; REL=Next`:                                 "https://api.github.com/x?page=2",
		`<?page=2>; title="a, b; rel=\"last\""; rel="foo next"`: "https://api.github.com/repos/a/b/issues?page=2",
		`<?page=2>; rel="last"; rel="next"`:                     "",
		`<?a=1,2>; rel=prev,<?a=3,4>;rel=next`:                  "https://api.github.com/repos/a/b/issues?a=3,4",
		`<https://api.github.com/x`:                             "",
	} {
		got := ""
		if u := nextLink(link, base); u != nil {
			got = u.String()
		}
		if got != want {
			t.Errorf("nextLink(%s) = %q, want %q", link, got, want)
		}
	}
}

// A page shorter than asked for can still have a next one, a cached page keeps
// its link through a 304 without one, and a link to another origin never gets
// the token.
func TestListFollowsLinks(t *testing.T) {
	var leaked atomic.Int32
	other := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { leaked.Add(1) }))
	defer other.Close()
	link := `</list?after=abc>; rel="next"`
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("ETag", `"v"`)
		if r.Header.Get("If-None-Match") != "" {
			w.WriteHeader(http.StatusNotModified)
			return
		}
		switch {
		case r.URL.Query().Get("page") == "1":
			w.Header().Set("Link", link)
			w.Write([]byte(`[1,2]`))
		case r.URL.Query().Get("after") == "abc", r.URL.Query().Get("page") == "2":
			w.Write([]byte(`[3]`))
		}
	}))
	defer srv.Close()
	g := &GitHub{BaseURL: srv.URL, Fetcher: fetcher(), Token: &Token{token: "t"}}
	read := func(c *Cache) string {
		t.Helper()
		p := g.start(ctx, c)
		items := p.list(srv.URL+"/list", "")
		if p.err != nil {
			t.Fatal(p.err)
		}
		return transition.String(items)
	}
	c := (*Cache)(nil).Next()
	if got := read(c); got != "[1,2,3]" {
		t.Fatalf("items = %s, want both pages", got)
	}
	if got := read(c.Next()); got != "[1,2,3]" {
		t.Fatalf("items over 304s = %s, want both pages", got)
	}
	link = `</list?per_page=100&page=1>; rel="next"`
	p := g.start(ctx, (*Cache)(nil).Next())
	if p.list(srv.URL+"/list", ""); p.err == nil || !strings.Contains(p.err.Error(), "links back") {
		t.Fatalf("a page that links to itself: err = %v", p.err)
	}
	link = `<` + other.URL + `/list?page=2>; rel="next"`
	if got := read((*Cache)(nil).Next()); got != "[1,2,3]" || leaked.Load() != 0 {
		t.Fatalf("items = %s with %d requests to the other origin, want both pages from this one", got, leaked.Load())
	}
}

// All polls share GitHub's 900 points a minute and 100 requests in flight.
func TestPollsShareTheQuota(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var inFlight, peak, sent atomic.Int32
		g := &GitHub{BaseURL: "http://github.test", Token: &Token{token: "t"}, Fetcher: NewFetcher(time.Now)}
		g.Fetcher.Client.Transport = roundTripFunc(func(r *http.Request) (*http.Response, error) {
			sent.Add(1)
			n := inFlight.Add(1)
			defer inFlight.Add(-1)
			for p := peak.Load(); n > p && !peak.CompareAndSwap(p, n); p = peak.Load() {
			}
			time.Sleep(time.Second)
			rec := httptest.NewRecorder()
			rec.WriteString(`{"status":"queued"}`)
			return rec.Result(), nil
		})
		for n := range 1000 {
			go func() {
				if _, _, err := g.Run(ctx, &Cache{}, Ref{Owner: "a", Repo: "b", Number: int64(n + 1)}); err != nil {
					t.Error(err)
				}
			}()
		}
		time.Sleep(59 * time.Second)
		if sent.Load() != 900 || peak.Load() != 100 {
			t.Errorf("a minute sent %d requests, at most %d at once; want 900 and 100", sent.Load(), peak.Load())
		}
		time.Sleep(10 * time.Second)
		synctest.Wait()
		if sent.Load() != 1000 {
			t.Errorf("the next minute brought it to %d requests, want all 1000", sent.Load())
		}
	})
}

// A response that spends the last of the primary quota pauses every watch.
func TestSpentQuotaPausesBeforeGitHubRefuses(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	reset := now.Add(40 * time.Minute)
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.Header().Set("X-RateLimit-Remaining", "0")
		w.Header().Set("X-RateLimit-Reset", fmt.Sprint(reset.Unix()))
		w.Write([]byte(`{"status":"queued"}`))
	}))
	defer srv.Close()
	g := &GitHub{BaseURL: srv.URL, Fetcher: NewFetcher(func() time.Time { return now }), Token: &Token{token: "t"}}
	r := Ref{Owner: "a", Repo: "b", Number: 1}
	if _, _, err := g.Run(ctx, &Cache{}, r); err != nil {
		t.Fatal(err)
	}
	var rl *RateLimitError
	if _, _, err := g.Run(ctx, &Cache{}, r); !errors.As(err, &rl) || !rl.Until.Equal(reset) || hits.Load() != 1 {
		t.Fatalf("err = %v after %d requests, want a pause until %v after 1", err, hits.Load(), reset)
	}
	now = reset
	if _, _, err := g.Run(ctx, &Cache{}, r); err != nil {
		t.Fatalf("after the reset: %v", err)
	}
}

func TestSecondaryLimitBacksOffWithoutACeiling(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	var q quota
	want := time.Minute
	for strike := 1; strike <= 100; strike++ {
		until := q.limit(&RateLimitError{}, now).Until
		if got := until.Sub(now); got != want {
			t.Fatalf("strike %d waits %v, want %v", strike, got, want)
		}
		if want > math.MaxInt64/2 {
			want = math.MaxInt64
		} else {
			want *= 2
		}
		q.cooldown = time.Time{}
	}
}

func TestRedirectsEndOnlyInALoop(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		var n int
		switch _, err := fmt.Sscanf(r.URL.Path, "/hop/%d", &n); {
		case err == nil && n < 25:
			http.Redirect(w, r, fmt.Sprintf("/hop/%d", n+1), http.StatusFound)
		case r.URL.Path == "/a":
			http.Redirect(w, r, "/b?token=s3cret", http.StatusFound)
		case r.URL.Path == "/b":
			http.Redirect(w, r, "/a#again", http.StatusFound)
		default:
			w.Write([]byte(`{"a":"done"}`))
		}
	}))
	defer srv.Close()
	fields := map[string]string{"a": "a"}
	if obs, _, err := PollJSON(ctx, fetcher(), &Cache{}, srv.URL+"/hop/0", nil, fields); err != nil || obs["a"] != "done" {
		t.Fatalf("25 redirects: %v, %v", obs, err)
	}
	hits.Store(0)
	_, _, err := PollJSON(ctx, fetcher(), &Cache{}, srv.URL+"/a", nil, fields)
	if err == nil || !strings.Contains(err.Error(), "redirect loop") || hits.Load() != 2 {
		t.Fatalf("a loop of two: err = %v after %d requests, want it refused after 2", err, hits.Load())
	}
}

// The request timeout covers each request and its body, not the whole poll.
func TestRequestTimeoutIsPerRequest(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		delay := 40 * time.Second
		f := NewFetcher(time.Now)
		f.Client.Transport = roundTripFunc(func(r *http.Request) (*http.Response, error) {
			select {
			case <-time.After(delay):
			case <-r.Context().Done():
				return nil, r.Context().Err()
			}
			rec := httptest.NewRecorder()
			rec.WriteString(`{}`)
			return rec.Result(), nil
		})
		tctx := WithRequestTimeout(ctx, time.Minute)
		for range 3 {
			if _, _, err := f.Get(tctx, &Cache{}, "http://x.test/", nil); err != nil {
				t.Fatalf("a 40s answer under a 1m timeout: %v", err)
			}
		}
		delay = time.Hour
		began := time.Now()
		_, _, err := f.Get(tctx, &Cache{}, "http://x.test/", nil)
		if took := time.Since(began); !errors.Is(err, context.DeadlineExceeded) || took != time.Minute {
			t.Fatalf("a hung request ended after %v with %v, want its deadline after 1m", took, err)
		}
	})
}

// A gh that hangs ends with the poll that ran it, and holds up no other.
func TestHungGHEndsWithItsPoll(t *testing.T) {
	dir := t.TempDir()
	started := filepath.Join(dir, "started")
	script := fmt.Sprintf("#!/bin/sh\n: > '%s'\nexec sleep 60\n", started)
	if err := os.WriteFile(filepath.Join(dir, "gh"), []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv("GITHUB_TOKEN", "")
	t.Setenv("GH_TOKEN", "")
	var tok Token
	cctx, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan string, 1)
	go func() { done <- tok.Get(cctx) }()
	for began := time.Now(); ; time.Sleep(time.Millisecond) {
		if _, err := os.Stat(started); err == nil {
			break
		}
		if time.Since(began) > 10*time.Second {
			t.Fatal("gh never ran")
		}
	}
	t.Setenv("GITHUB_TOKEN", "other")
	other := make(chan string, 1)
	go func() { other <- tok.Get(ctx) }()
	select {
	case got := <-other:
		if got != "other" {
			t.Fatalf("token = %q", got)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("a hung gh held up another poll")
	}
	cancel()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("gh outlived its poll")
	}
}
