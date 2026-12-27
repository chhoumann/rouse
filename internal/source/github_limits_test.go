package source

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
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

// A workflow whose newest run is not on the first page reads as that run, and
// one that never ran on the default branch stays unknown. Each takes a look at
// its own runs, however many the repository has. A workflow that is disabled or
// whose file is deleted takes none, and is gone.
func TestRepoReadsTheOwnRunsOfAWorkflowOffTheNewestPage(t *testing.T) {
	srv := fakegithub.New()
	defer srv.Close()
	srv.SetRepo("acme/app", func(r *fakegithub.Repo) {
		for n := range int64(200) {
			r.Runs = append(r.Runs, run("Old", 9, n+1, "success"))
		}
		r.Runs = append(r.Runs, run("Off", 8, 1, "failure"), run("Build", 1, 1, "failure"))
		r.DeletedWorkflows, r.WorkflowStates = []int64{9}, map[int64]string{8: "disabled_manually"}
		for n := range int64(230) {
			r.Runs = append(r.Runs, run("Sync", 2, n+1, "success"))
		}
	})
	rp := &repoPoller{t: t, g: githubFor(srv)}
	poll := func(want string, lists, own int) {
		t.Helper()
		listsBefore, ownBefore := srv.Requests("/actions/runs"), srv.Requests("/actions/workflows/")
		obs, _ := rp.poll()
		if got := transition.String(obs["workflows"]); got != want {
			t.Errorf("workflows = %s, want %s", got, want)
		}
		if got := srv.Requests("/actions/runs") - listsBefore; got != lists {
			t.Errorf("read %d pages of the repository's runs, want %d", got, lists)
		}
		if got := srv.Requests("/actions/workflows/") - ownBefore; got != own {
			t.Errorf("read %d pages of single workflows' runs, want %d", got, own)
		}
	}
	poll(`{"workflow:Build":"failure","workflow:Sync":"success"}`, 2, 1)
	if _, changed := rp.poll(); changed {
		t.Error("an unchanged poll reported a change")
	}

	srv.SetRepo("acme/app", func(r *fakegithub.Repo) {
		pr := run("PR only", 3, 1, "failure")
		pr.HeadBranch, pr.Event = "feature", "pull_request"
		r.Runs = append(r.Runs, pr)
	})
	poll(`{"workflow:Build":"failure","workflow:PR only":"unknown","workflow:Sync":"success"}`, 2, 2)
}

// A run on the default branch moves every page of the repository's runs. A poll
// reads only the newest one anew, also in a repository with a workflow that
// never runs there.
func TestRepoReadsOnePageOfRunsAfterAPush(t *testing.T) {
	srv := fakegithub.New()
	defer srv.Close()
	push := func(n int64) {
		srv.SetRepo("acme/app", func(r *fakegithub.Repo) { r.Runs = append(r.Runs, run("CI", 1, n, "success")) })
	}
	srv.SetRepo("acme/app", func(r *fakegithub.Repo) {
		pr := run("PR only", 3, 1, "success")
		pr.HeadBranch, pr.Event = "feature", "pull_request"
		r.Runs = append(r.Runs, pr)
	})
	for n := range int64(1000) {
		push(n + 1)
	}
	rp := &repoPoller{t: t, g: githubFor(srv)}
	rp.poll()
	before := srv.FullResponses()
	push(1001)
	rp.poll()
	if got := srv.FullResponses() - before; got != 1 {
		t.Errorf("a poll after one push read %d pages anew, want 1", got)
	}
}

// GitHub serves the newest 1000 runs of a filtered list, though its count and
// links go on. A re-run of a workflow whose newest run is older is still news.
func TestRepoReportsARerunOlderThanTheRunsGitHubLists(t *testing.T) {
	srv := fakegithub.New()
	defer srv.Close()
	srv.SetRepo("acme/app", func(r *fakegithub.Repo) {
		r.Runs = append(r.Runs, run("Release", 1, 1, "success"))
		for n := range int64(1000) {
			r.Runs = append(r.Runs, run("CI", 2, n+1, "success"))
		}
	})
	rp := &repoPoller{t: t, g: githubFor(srv)}
	rp.poll()
	srv.SetRepo("acme/app", func(r *fakegithub.Repo) { r.Runs[0].Conclusion, r.Runs[0].RunAttempt = "failure", 2 })
	obs, _ := rp.poll()
	if got, want := transition.String(obs["workflows"]), `{"workflow:CI":"success","workflow:Release":"failure"}`; got != want {
		t.Errorf("workflows after the re-run failed = %s, want %s", got, want)
	}
}

// Runs for pull requests from a fork's branch of the default branch's name never
// hide a workflow's newest run on the default branch itself, also when a page of
// its own runs holds nothing else.
func TestRepoReadsAWorkflowsRunsPastThoseForPullRequests(t *testing.T) {
	srv := fakegithub.New()
	defer srv.Close()
	fork := func(name string, id, count int64) []fakegithub.Check {
		var runs []fakegithub.Check
		for n := range count {
			r := run(name, id, n+2, "success")
			r.Event = "pull_request"
			runs = append(runs, r)
		}
		return runs
	}
	srv.SetRepo("acme/app", func(r *fakegithub.Repo) {
		r.Runs = append(r.Runs, run("Lint", 1, 1, "failure"))
		r.Runs = append(r.Runs, fork("Lint", 1, 100)...)
		r.Runs = append(r.Runs, fork("PR only", 3, 200)...)
		for n := range int64(1000) {
			r.Runs = append(r.Runs, run("Sync", 2, n+1, "success"))
		}
	})
	rp := &repoPoller{t: t, g: githubFor(srv)}
	poll := func(want string) {
		t.Helper()
		obs, _ := rp.poll()
		if got := transition.String(obs["workflows"]); got != want {
			t.Errorf("workflows = %s, want %s", got, want)
		}
	}
	quiet := `{"workflow:Lint":"failure","workflow:PR only":"unknown","workflow:Sync":"success"}`
	poll(quiet)

	srv.SetRepo("acme/app", func(r *fakegithub.Repo) { r.Runs = append(r.Runs, fork("PR only", 3, 201)[200]) })
	poll(quiet)

	// A burst of them after a run on the default branch hides nothing either.
	srv.SetRepo("acme/app", func(r *fakegithub.Repo) {
		r.Runs = append(r.Runs, run("PR only", 3, 203, "failure"))
		r.Runs = append(r.Runs, fork("PR only", 3, 352)[202:]...)
	})
	poll(`{"workflow:Lint":"failure","workflow:PR only":"failure","workflow:Sync":"success"}`)
}

// Where the lists for the default branch and for releases both go on, a
// workflow's newest run may be in either. A run on the branch newer than the
// releases on the newest page settles both.
func TestRepoFindsAWorkflowsNewestRunInEitherList(t *testing.T) {
	srv := fakegithub.New()
	defer srv.Close()
	release := func(name string, id, number int64, conclusion string) fakegithub.Check {
		r := run(name, id, number, conclusion)
		r.Event, r.HeadBranch = "release", "v1"
		return r
	}
	srv.SetRepo("acme/app", func(r *fakegithub.Repo) {
		r.Runs = append(r.Runs,
			release("Publish", 1, 1, "failure"),
			run("Pack", 2, 1, "success"), release("Pack", 2, 2, "failure"),
			release("Sign", 3, 1, "failure"), run("Sign", 3, 2, "success"))
		for n := range int64(101) {
			r.Runs = append(r.Runs, release("Notes", 4, n+1, "success"))
		}
		r.Runs = append(r.Runs, run("Build", 5, 1, "failure"))
		for n := range int64(101) {
			r.Runs = append(r.Runs, run("Sync", 6, n+1, "success"))
		}
	})
	obs, _ := (&repoPoller{t: t, g: githubFor(srv)}).poll()
	want := `{"workflow:Build":"failure","workflow:Notes":"success","workflow:Pack":"failure","workflow:Publish":"failure","workflow:Sign":"success","workflow:Sync":"success"}`
	if got := transition.String(obs["workflows"]); got != want {
		t.Errorf("workflows = %s, want %s", got, want)
	}
	for id, want := range map[int]int{1: 2, 2: 2, 3: 2, 4: 1, 5: 1, 6: 0} {
		if got := srv.Requests(fmt.Sprintf("/actions/workflows/%d/runs", id)); got != want {
			t.Errorf("asked workflow %d for its runs %d times, want %d", id, got, want)
		}
	}
}

// The newest release run of a workflow whose file is deleted says nothing about
// it once the default branch has runs off the newest page, one of which may be
// newer. That holds with other workflows left, and with none.
func TestRepoDropsADeletedWorkflowBehindTheNewestPage(t *testing.T) {
	for name, deleted := range map[string][]int64{"others left": {1}, "no folder": {1, 2}} {
		t.Run(name, func(t *testing.T) {
			srv := fakegithub.New()
			defer srv.Close()
			srv.SetRepo("acme/app", func(r *fakegithub.Repo) {
				old := run("Build", 1, 1, "failure")
				old.Event, old.HeadBranch = "release", "v1"
				r.Runs = append(r.Runs, old, run("Build", 1, 2, "success"))
				for n := range int64(101) {
					r.Runs = append(r.Runs, run("Sync", 2, n+1, "success"))
				}
				r.DeletedWorkflows = deleted
			})
			rp := &repoPoller{t: t, g: githubFor(srv)}
			obs, _ := rp.poll()
			if got, want := transition.String(obs["workflows"]), `{"workflow:Sync":"success"}`; got != want {
				t.Errorf("workflows = %s, want %s", got, want)
			}
			if _, changed := rp.poll(); changed {
				t.Error("an unchanged poll reported a change")
			}
		})
	}
}

// ranLongAgo is a repository whose workflow Build, 1, last ran on the default
// branch before the newest page of runs, and failed.
func ranLongAgo(r *fakegithub.Repo) {
	r.Runs = append(r.Runs, run("Build", 1, 1, "failure"), run("Deploy", 3, 1, "success"))
	for n := range int64(101) {
		r.Runs = append(r.Runs, run("Sync", 2, n+1, "success"))
	}
}

// A poll that another request fails, while it handles the first page of a
// workflow's runs, knows nothing about the next page. The poll after it reads on.
func TestRepoReadsAWorkflowsRunsOnAfterAFailedPoll(t *testing.T) {
	srv := fakegithub.New()
	defer srv.Close()
	srv.SetRepo("acme/app", ranLongAgo)
	g := githubFor(srv)
	firstPage := pageURL(g.repoURL(acmeApp, "/actions/workflows/1/runs?exclude_pull_requests=true&branch=main"), perPage, 1)
	// The first page is far longer than GitHub's, so that the failure, sent once
	// the page is in the cache, arrives before the poll is done with it.
	pulls := make([]string, 50_000)
	for i := range pulls {
		pulls[i] = fmt.Sprintf(`{"id":%d,"workflow_id":1,"event":"pull_request"}`, 1_000_000-i)
	}
	first := []byte(`{"workflow_runs":[` + strings.Join(pulls, ",") + `]}`)
	var failing atomic.Pointer[Cache] // the cache of the poll to fail
	flaky(srv, func(w http.ResponseWriter, r *http.Request) bool {
		switch {
		case strings.HasSuffix(r.URL.Path, "/workflows/1/runs") && r.URL.Query().Get("page") == "1":
			w.Header().Set("Link", `<?exclude_pull_requests=true&branch=main&per_page=100&page=2>; rel="next"`)
			w.Write(first)
		case strings.HasSuffix(r.URL.Path, "/workflows/1/runs"):
			w.Write([]byte(`{"workflow_runs":[{"id":1,"workflow_id":1,"run_number":1,"event":"push","name":"Build","status":"completed","conclusion":"failure"}]}`))
		case strings.HasSuffix(r.URL.Path, "/workflows/3/runs") && failing.Load() != nil:
			for r.Context().Err() == nil {
				if e, _ := failing.Load().load(firstPage); e.list != "" {
					break
				}
				runtime.Gosched()
			}
			w.WriteHeader(http.StatusBadGateway)
		default:
			return false
		}
		return true
	})
	for range 3 { // Now and then the failure arrives before the poll handles the page.
		next := (*Cache)(nil).Next()
		failing.Store(next)
		if _, _, _, err := g.Repo(ctx, next, RepoCursor{}, acmeApp, nil); !isStatus(err, http.StatusBadGateway) {
			t.Fatalf("err = %v, want the 502", err)
		}
		failing.Store(nil)
		obs, _ := (&repoPoller{t: t, g: g, cache: next.Keep()}).poll()
		if got, want := transition.String(obs["workflows"]), `{"workflow:Build":"failure","workflow:Deploy":"success","workflow:Sync":"success"}`; got != want {
			t.Fatalf("workflows after a failed poll = %s, want %s", got, want)
		}
	}
}

// A token that may not read the repository's files costs the watch only the
// workflows off the newest page of runs, and one warning.
func TestRepoWithoutAccessToContents(t *testing.T) {
	srv := fakegithub.New()
	defer srv.Close()
	srv.SetRepo("acme/app", func(r *fakegithub.Repo) { ranLongAgo(r); r.ContentsDenied = true })
	srv.SetIssue("acme/app#1", func(i *fakegithub.Issue) { i.Title = "hi" })
	var log bytes.Buffer
	rp := &repoPoller{t: t, g: githubFor(srv)}
	rp.g.Log = slog.New(slog.NewTextHandler(&log, nil))
	obs, _ := rp.poll()
	if got, want := transition.String(obs["workflows"]), `{"workflow:Build":"unknown","workflow:Deploy":"unknown","workflow:Sync":"success"}`; got != want {
		t.Errorf("workflows = %s, want %s", got, want)
	}
	if len(obs["issues"].(map[string]any)) != 1 {
		t.Errorf("issues = %v, want the open one", obs["issues"])
	}
	if _, changed := rp.poll(); changed {
		t.Error("an unchanged poll reported a change")
	}
	srv.Fail("/issues")
	rp.failing()
	srv.Fail("")
	rp.poll()
	if got := log.String(); strings.Count(got, "level=WARN") != 1 || !strings.Contains(got, `repo=acme/app permission="Contents: read"`) {
		t.Errorf("four polls logged %q, want one warning that names the permission", got)
	}
	srv.SetRepo("acme/app", func(r *fakegithub.Repo) { r.ContentsDenied = false })
	obs, _ = rp.poll()
	if got, want := transition.String(obs["workflows"]), `{"workflow:Build":"failure","workflow:Deploy":"success","workflow:Sync":"success"}`; got != want {
		t.Errorf("workflows with the permission = %s, want %s", got, want)
	}
}

// GitHub answers 403 for a rate limit too. On the workflow folder, that pauses
// every poll as anywhere else, and is no missing permission.
func TestRepoRateLimitOnTheWorkflowFolderFailsThePoll(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	for name, tc := range map[string]struct {
		header, value, body string
		until               time.Time
	}{
		"primary":     {"X-RateLimit-Reset", fmt.Sprint(now.Add(time.Hour).Unix()), "", now.Add(time.Hour)},
		"retry after": {"Retry-After", "90", "", now.Add(90 * time.Second)},
		"secondary":   {"X-RateLimit-Remaining", "4999", `{"message":"You have exceeded a secondary rate limit."}`, now.Add(time.Minute)},
	} {
		t.Run(name, func(t *testing.T) {
			srv := fakegithub.New()
			defer srv.Close()
			srv.SetRepo("acme/app", ranLongAgo)
			flaky(srv, func(w http.ResponseWriter, r *http.Request) bool {
				if !strings.Contains(r.URL.Path, "/contents/") {
					return false
				}
				w.Header().Set("X-RateLimit-Remaining", "0")
				w.Header().Set(tc.header, tc.value)
				w.WriteHeader(http.StatusForbidden)
				w.Write([]byte(tc.body))
				return true
			})
			var log bytes.Buffer
			rp := &repoPoller{t: t, g: githubFor(srv)}
			rp.g.Fetcher = NewFetcher(func() time.Time { return now })
			rp.g.Log = slog.New(slog.NewTextHandler(&log, nil))
			for _, poll := range []string{"limited", "paused"} {
				before := srv.Requests("")
				rl, ok := errors.AsType[*RateLimitError](rp.failing())
				if !ok || !rl.Until.Equal(tc.until) {
					t.Fatalf("%s poll: rate limit = %v, want one until %v", poll, rl, tc.until)
				}
				if sent := srv.Requests("") - before; poll == "paused" && sent != 0 {
					t.Errorf("sent %d requests during the pause", sent)
				}
			}
			if log.Len() != 0 {
				t.Errorf("logged %q, want nothing", log.String())
			}
		})
	}
}

// A workflow that is gone between the list of workflows and its own runs keeps
// its last state. A failed poll with a 404 would wake as a permanent error.
func TestRepoWorkflowGoneSinceItWasListedIsUnknown(t *testing.T) {
	srv := fakegithub.New()
	defer srv.Close()
	srv.SetRepo("acme/app", func(r *fakegithub.Repo) {
		old := run("Build", 1, 1, "success")
		old.Event, old.HeadBranch = "release", "v1"
		r.Runs = append(r.Runs, old, run("Build", 1, 2, "failure"))
		for n := range int64(101) {
			r.Runs = append(r.Runs, run("Sync", 2, n+1, "success"))
		}
	})
	flaky(srv, func(w http.ResponseWriter, r *http.Request) bool {
		gone := strings.HasSuffix(r.URL.Path, "/workflows/1/runs")
		if gone {
			http.NotFound(w, r)
		}
		return gone
	})
	obs, _ := (&repoPoller{t: t, g: githubFor(srv)}).poll()
	if got, want := transition.String(obs["workflows"]), `{"workflow:Build":"unknown","workflow:Sync":"success"}`; got != want {
		t.Errorf("workflows = %s, want %s", got, want)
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

// flaky wraps srv so that intercept can answer a request in its place.
func flaky(srv *fakegithub.Server, intercept func(w http.ResponseWriter, r *http.Request) bool) {
	next := srv.Config.Handler
	srv.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !intercept(w, r) {
			next.ServeHTTP(w, r)
		}
	})
}

// failing polls once, wants an error, and keeps what the poll read.
func (rp *repoPoller) failing() error {
	rp.t.Helper()
	next := rp.cache.Next()
	_, _, _, err := rp.g.Repo(ctx, next, rp.cur, acmeApp, rp.keeps)
	if err == nil {
		rp.t.Fatal("the poll succeeded, want an error")
	}
	rp.cache = next.Keep()
	return err
}

// A list of exactly two full pages grows by one, and GitHub refuses the page
// that holds it. The poll that goes on from the two must still ask for it.
func TestResumedListStillLooksPastAFullLastPage(t *testing.T) {
	for field, list := range map[string]func(*fakegithub.PR) *[]fakegithub.Comment{
		"reviews":  func(p *fakegithub.PR) *[]fakegithub.Comment { return &p.Reviews },
		"comments": func(p *fakegithub.PR) *[]fakegithub.Comment { return &p.ReviewComments },
	} {
		t.Run(field, func(t *testing.T) {
			srv := fakegithub.New()
			defer srv.Close()
			path := "/pulls/1/" + field
			var refuse atomic.Bool
			flaky(srv, func(w http.ResponseWriter, r *http.Request) bool {
				if !strings.HasSuffix(r.URL.Path, path) || r.URL.Query().Get("page") != "3" || !refuse.CompareAndSwap(true, false) {
					return false
				}
				w.Header().Set("Retry-After", "0")
				w.WriteHeader(http.StatusTooManyRequests)
				return true
			})
			srv.SetRepo("acme/app", func(*fakegithub.Repo) {})
			add := func(from, n int64) {
				srv.SetPR("acme/app#1", func(p *fakegithub.PR) {
					p.HeadSHA = "s"
					for id := from; id < from+n; id++ {
						*list(p) = append(*list(p), fakegithub.Comment{ID: id, User: "bob", State: "APPROVED", Body: "x"})
					}
				})
			}
			add(1000, 200)
			rp := &repoPoller{t: t, g: githubFor(srv)}
			rp.poll()
			add(10, 1) // Older than any other, so the repository's list hides it.
			refuse.Store(true)
			var rl *RateLimitError
			if err := rp.failing(); !errors.As(err, &rl) || refuse.Load() {
				t.Fatalf("err = %v, want page 3 refused", err)
			}
			if obs, _ := rp.poll(); ids(obs[field]) != "10" {
				t.Fatalf("%s = %s, want the 201st", field, ids(obs[field]))
			}
		})
	}
}

// A page that is no good is read again once GitHub has recovered, though the
// pull request has not changed, and so are the pages that led to it.
func TestBadPageIsNeverResumed(t *testing.T) {
	for name, tc := range map[string]struct {
		page, body, link string
		status           int
	}{
		"malformed":            {page: "1", body: `[{"id":`},
		"not a list":           {page: "1", body: `{"message":"oops"}`},
		"malformed later":      {page: "2", body: `<html>`},
		"link to itself":       {page: "1", body: `[]`, link: `<%s>; rel="next"`},
		"link that is no URL":  {page: "1", body: `[]`, link: `<http://[bad>; rel="next"`},
		"link to nothing":      {page: "1", body: `[]`, link: `</gone?page=2>; rel="next"`},
		"link to another list": {page: "1", body: `[]`, link: `</repos/acme/app?page=2>; rel="next"`},
	} {
		for _, path := range []string{"/pulls/1/reviews", "/pulls/1/comments", "/issues"} {
			t.Run(name+path, func(t *testing.T) {
				srv := fakegithub.New()
				defer srv.Close()
				var broken atomic.Bool
				broken.Store(true)
				flaky(srv, func(w http.ResponseWriter, r *http.Request) bool {
					if !broken.Load() || !strings.HasSuffix(r.URL.Path, "/app"+path) || r.URL.Query().Get("page") != tc.page {
						return false
					}
					w.Header().Set("ETag", `"bad"`)
					if link := tc.link; link != "" {
						w.Header().Set("Link", strings.ReplaceAll(link, "%s", r.URL.RequestURI()))
					}
					w.Write([]byte(tc.body))
					return true
				})
				srv.SetRepo("acme/app", func(*fakegithub.Repo) {})
				srv.SetPR("acme/app#1", func(p *fakegithub.PR) {
					p.HeadSHA = "s"
					for id := range int64(120) {
						p.Reviews = append(p.Reviews, fakegithub.Comment{ID: id + 1, User: "bob", State: "APPROVED"})
						p.ReviewComments = append(p.ReviewComments, fakegithub.Comment{ID: id + 1, User: "bob", Body: "x"})
					}
				})
				for n := range 120 {
					srv.SetIssue(fmt.Sprintf("acme/app#%d", n+2), func(i *fakegithub.Issue) { i.Title = "t" })
				}
				rp := &repoPoller{t: t, g: githubFor(srv)}
				rp.failing()
				rp.failing()
				broken.Store(false)
				obs, _ := rp.poll()
				if r, i, c := len(obs["reviews"].([]any)), len(obs["issues"].(map[string]any)), len(rp.cur.PRComments[1]); r != 120 || i != 120 || c != 120 {
					t.Fatalf("once healthy read %d reviews, %d issues and %d review comments, want 120 of each", r, i, c)
				}
			})
		}
	}
}

func TestPollJSONReadsAMalformedDocumentAgain(t *testing.T) {
	body := `{"a":`
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("If-None-Match") != "" {
			w.WriteHeader(http.StatusNotModified)
			return
		}
		w.Header().Set("ETag", `"v"`)
		w.Write([]byte(body))
	}))
	defer srv.Close()
	c := (*Cache)(nil).Next()
	if _, _, err := PollJSON(ctx, fetcher(), c, srv.URL, nil, map[string]string{"a": "a"}); err == nil {
		t.Fatal("a malformed document was accepted")
	}
	body = `{"a":"b"}`
	if obs, _, err := PollJSON(ctx, fetcher(), c.Keep().Next(), srv.URL, nil, map[string]string{"a": "a"}); err != nil || obs["a"] != "b" {
		t.Fatalf("obs = %v, err %v; want the recovered document", obs, err)
	}
}

// Polls that keep failing hold on to what the next one can use, not to every
// head or pull request they ever saw.
func TestFailingPollsKeepOnlyTheCurrentSubject(t *testing.T) {
	srv := fakegithub.New()
	defer srv.Close()
	srv.SetRepo("acme/app", func(*fakegithub.Repo) {})
	var last atomic.Value // the reviews request fails once the other lists are in
	last.Store("")
	flaky(srv, func(w http.ResponseWriter, r *http.Request) bool {
		if !strings.HasSuffix(r.URL.Path, last.Load().(string)+"/reviews") {
			return false
		}
		time.Sleep(50 * time.Millisecond)
		w.WriteHeader(http.StatusServiceUnavailable)
		return true
	})
	push := func(n, head int) {
		srv.SetPR(fmt.Sprintf("acme/app#%d", n), func(p *fakegithub.PR) { p.State, p.HeadSHA = "open", fmt.Sprintf("head%d", head) })
	}

	t.Run("pushes to a pull request", func(t *testing.T) {
		g, c := githubFor(srv), (*Cache)(nil)
		for head := range 10 {
			push(7, head)
			next := c.Next()
			if _, _, err := g.PR(ctx, next, Ref{Owner: "acme", Repo: "app", Number: 7}); err == nil {
				t.Fatal("a poll with failing reviews succeeded")
			}
			c = next.Keep()
			for url := range c.entries {
				if strings.Contains(url, "head") && !strings.Contains(url, fmt.Sprintf("head%d", head)) {
					t.Fatalf("after head%d the cache still holds %s", head, url)
				}
			}
			// The pull request and its lists but the reviews.
			if len(c.entries) != 6 {
				t.Fatalf("after %d failures the cache holds %d entries, want 6", head+1, len(c.entries))
			}
		}
	})
	t.Run("pull requests that come and go", func(t *testing.T) {
		srv.SetPR("acme/app#7", func(p *fakegithub.PR) { p.State = "closed" })
		rp := &repoPoller{t: t, g: githubFor(srv)}
		size := 0
		for n := 10; n < 20; n++ {
			push(n, 0)
			rp.failing()
			if size == 0 {
				size = len(rp.cache.entries)
			}
			if got := len(rp.cache.entries); got != size {
				t.Fatalf("with one pull request open the cache went from %d entries to %d", size, got)
			}
			srv.SetPR(fmt.Sprintf("acme/app#%d", n), func(p *fakegithub.PR) { p.State = "closed" })
		}
	})
	t.Run("cursors into a list", func(t *testing.T) {
		n := 0
		pages := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch after := r.URL.Query().Get("after"); {
			case after == "":
				n++
				w.Header().Set("Link", fmt.Sprintf(`</list?after=a%d>; rel="next"`, n))
			case strings.HasPrefix(after, "a"):
				w.Header().Set("Link", fmt.Sprintf(`</list?after=b%d>; rel="next"`, n))
			default:
				w.Header().Set("Retry-After", "0")
				w.WriteHeader(http.StatusTooManyRequests)
				return
			}
			fmt.Fprintf(w, `[%d]`, n)
		}))
		defer pages.Close()
		g, c := &GitHub{BaseURL: pages.URL, Fetcher: fetcher(), Token: &Token{token: "t"}}, (*Cache)(nil)
		for range 5 {
			next := c.Next()
			p := g.start(ctx, next)
			if p.list(pages.URL+"/list", ""); p.err == nil {
				t.Fatal("a refused page was no error")
			}
			if c = next.Keep(); len(c.entries) != 2 {
				t.Fatalf("the cache holds %d pages, want the 2 of this poll", len(c.entries))
			}
		}
	})
}

// A poll refused before it gets to the pull requests loses nothing an earlier one
// read of them.
func TestProgressSurvivesAPollRefusedEarly(t *testing.T) {
	srv := fakegithub.New()
	defer srv.Close()
	var refused atomic.Value
	refused.Store("/pulls/9/reviews")
	flaky(srv, func(w http.ResponseWriter, r *http.Request) bool {
		if path := refused.Load().(string); path == "" || !strings.HasSuffix(r.URL.Path, path) {
			return false
		}
		time.Sleep(50 * time.Millisecond) // The others are in by then.
		w.Header().Set("Retry-After", "0")
		w.WriteHeader(http.StatusTooManyRequests)
		return true
	})
	srv.SetRepo("acme/app", func(*fakegithub.Repo) {})
	for n := 1; n <= 9; n++ {
		srv.SetPR(fmt.Sprintf("acme/app#%d", n), func(p *fakegithub.PR) {
			p.HeadSHA, p.Reviews = "s", []fakegithub.Comment{{ID: int64(n), User: "bob", State: "APPROVED"}}
		})
	}
	rp := &repoPoller{t: t, g: githubFor(srv)}
	rp.failing()
	refused.Store("/app/issues")
	rp.failing()
	refused.Store("")
	before := srv.Requests("/reviews")
	obs, _ := rp.poll()
	if got := ids(obs["reviews"]); got != "9 8 7 6 5 4 3 2 1" {
		t.Errorf("reviews = %s, want all nine", got)
	}
	if got := srv.Requests("/reviews") - before; got != 1 {
		t.Errorf("sent %d review requests, want the refused one alone", got)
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
		u, err := nextLink(link, base)
		if err != nil {
			t.Errorf("nextLink(%s): %v", link, err)
		}
		if u != nil {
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
		rl, _, _ := q.limit(&RateLimitError{}, now)
		until := rl.Until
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
