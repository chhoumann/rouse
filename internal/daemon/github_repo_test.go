package daemon

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/chhoumann/rouse/internal/api"
	"github.com/chhoumann/rouse/internal/fakegithub"
	"github.com/chhoumann/rouse/internal/transition"
)

// A burst between two polls reaches the wake whole, however long it is.
func TestRepoBurstKeepsEveryCommentAndReview(t *testing.T) {
	t.Parallel()
	gh := fakegithub.New()
	defer gh.Close()
	gh.SetRepo("acme/app", func(*fakegithub.Repo) {})
	gh.SetPR("acme/app#1", func(p *fakegithub.PR) { p.Title, p.HeadSHA = "fix", "s" })
	h := startGitHub(t, gh)
	w := h.watch(api.WatchSpec{Kind: "github.repo", Ref: "acme/app", Target: "a", Interval: "20ms"})
	h.polled(w.ID)

	gh.SetPR("acme/app#1", func(p *fakegithub.PR) {
		for n := range int64(30) {
			p.Comments = append(p.Comments, fakegithub.Comment{ID: 100 + n, User: "bob", Body: "hm"})
			p.Reviews = append(p.Reviews, fakegithub.Comment{ID: 200 + n, User: "carol", State: "APPROVED"})
		}
	})
	h.polled(w.ID)
	h.polled(w.ID)
	comments, reviews := map[string]bool{}, map[string]bool{}
	events := h.events(w.Subject)
	if len(events) == 0 {
		t.Fatal("the burst never woke")
	}
	state := repoEvent(t, events[len(events)-1]).State
	for _, c := range state.Comments {
		comments[c.ID.String()] = true
	}
	for _, r := range state.Reviews {
		reviews[r.ID.String()] = true
	}
	for n := range 30 {
		if c, r := fmt.Sprint(100+n), fmt.Sprint(200+n); !comments[c] || !reviews[r] {
			t.Errorf("comment %s kept: %v, review %s kept: %v", c, comments[c], r, reviews[r])
		}
	}
	// Quiet polls after it stay quiet.
	h.polled(w.ID)
	if after := h.events(w.Subject); len(after) != len(events) {
		t.Errorf("quiet polls after the burst woke: %v", summaries(after))
	}
}

// A new watch that ignores everyone on GitHub's newest page of comments still
// starts from the ones before them.
func TestRepoBaselineReadsPastIgnoredComments(t *testing.T) {
	t.Parallel()
	gh := fakegithub.New()
	defer gh.Close()
	gh.SetRepo("acme/app", func(*fakegithub.Repo) {})
	gh.SetIssue("acme/app#1", func(i *fakegithub.Issue) {
		i.Title, i.Comments = "flaky", []fakegithub.Comment{{ID: 1, User: "alice", Body: "fails on CI"}}
		for n := range int64(120) {
			i.Comments = append(i.Comments, fakegithub.Comment{ID: 2 + n, User: "ci-bot", Body: "retrying"})
		}
	})
	h := startGitHub(t, gh)
	bot, yes := "ci-bot", true
	w := h.watch(api.WatchSpec{Kind: "github.repo", Ref: "acme/app", Target: "a", Interval: "1h", Policy: api.PolicySpec{
		EmitInitial: &yes, Ignore: []transition.Filter{{Field: "comments", Match: transition.Match{"author": {Equals: &bot}}}},
	}})
	events := h.events(w.Subject)
	if len(events) != 1 {
		t.Fatalf("events = %v, want the first observation", summaries(events))
	}
	if c := repoEvent(t, events[0]).State.Comments; len(c) != 1 || c[0].Author != "alice" {
		t.Fatalf("comments = %+v, want alice's from page 2", c)
	}
}

// Stored items on closed issues go only when a new item changes the list
// anyway, and a new item stays wherever it is.
func TestRepoRetiresItemsOfClosedIssues(t *testing.T) {
	k := newKinds(nil, nil)["github.repo"]
	policy, err := api.Resolve(k.Defaults())
	if err != nil {
		t.Fatal(err)
	}
	comment := func(id, number int) any {
		return map[string]any{"id": id, "kind": "comment", "number": number, "author": "a", "body": "b", "created_at": fmt.Sprintf("2026-01-01T00:00:%02dZ", id)}
	}
	observe := func(prev transition.Snapshot, open []string, comments ...any) (transition.Snapshot, *transition.Transition) {
		t.Helper()
		issues := map[string]any{}
		for _, n := range open {
			issues[n] = map[string]any{"title": "t"}
		}
		next, tr, err := evaluateWatch(k, prev, transition.Observation{
			"issues": issues, "prs": map[string]any{}, "comments": comments, "reviews": []any{}, "workflows": map[string]any{},
		}, policy, time.Now())
		if err != nil {
			t.Fatal(err)
		}
		return next, tr
	}
	stored := func(s transition.Snapshot) (out string) {
		for _, c := range list(s.Fields["comments"]) {
			out += field(c, "id") + " "
		}
		return out
	}
	s, _ := observe(transition.Snapshot{}, []string{"#1", "#2"}, comment(1, 1), comment(2, 2), comment(3, 1))
	s, _ = observe(s, []string{"#2"})
	if got := stored(s); got != "3 2 1 " {
		t.Fatalf("closing #1 left comments %s, want all of them", got)
	}
	if _, tr := observe(s, []string{"#2"}); tr != nil {
		t.Fatalf("a quiet poll moved %v", tr.Changed)
	}
	if s, _ = observe(s, []string{"#2"}, comment(4, 1)); stored(s) != "4 2 " {
		t.Fatalf("comments = %s, want the new one on closed #1 and the one on open #2", stored(s))
	}
}

// A request may take as long as the watch's own interval, and no longer. A
// watch faster than the default gives it the default interval.
func TestRequestDeadlineFollowsTheWatchInterval(t *testing.T) {
	for interval, want := range map[string]time.Duration{"5m": 5 * time.Minute, "10ms": api.DefaultInterval} {
		t.Run(interval, func(t *testing.T) {
			cfg := testConfig(t)
			cfg.DB = filepath.Join(t.TempDir(), "rouse.db")
			synctest.Test(t, func(t *testing.T) {
				d, err := New(cfg, quiet())
				if err != nil {
					t.Fatal(err)
				}
				defer d.Close()
				delay := want - time.Second
				d.fetcher.Client.Transport = roundTripFunc(func(r *http.Request) (*http.Response, error) {
					select {
					case <-time.After(delay):
						rec := httptest.NewRecorder()
						rec.WriteString(`{"s":"up"}`)
						return rec.Result(), nil
					case <-r.Context().Done():
						return nil, r.Context().Err()
					}
				})
				add := func() (time.Duration, error) {
					spec := api.WatchSpec{Kind: "http.json", Ref: "http://x.test/", Fields: map[string]string{"s": "s"}, Target: "a", Interval: interval}
					w, err := d.prepareWatch(&spec, time.Now(), true)
					if err != nil {
						t.Fatal(err)
					}
					began := time.Now()
					_, err = d.addWatch(context.Background(), spec, w, false)
					return time.Since(began), err
				}
				if _, err := add(); err != nil {
					t.Errorf("an answer after %v: %v", delay, err)
				}
				delay = 24 * time.Hour
				if took, err := add(); !errors.Is(err, context.DeadlineExceeded) || took != want {
					t.Errorf("a hung request ended after %v with %v, want its deadline after %v", took, err, want)
				}
			})
		})
	}
}

// A repository too large for one rate-limit window loads over several, each
// going on where the last one stopped, while other watches still wake.
func TestLargeRepoLoadsAcrossRateLimitWindows(t *testing.T) {
	t.Parallel()
	gh := fakegithub.New()
	defer gh.Close()
	gh.SetRepo("acme/app", func(*fakegithub.Repo) {})
	const pulls, budget = 120, 60
	for n := 1; n <= pulls; n++ {
		gh.SetPR(fmt.Sprintf("acme/app#%d", n), func(p *fakegithub.PR) {
			p.Title, p.HeadSHA = "change", "s"
			p.Reviews = []fakegithub.Comment{{ID: int64(n), User: "bob", State: "APPROVED"}}
		})
	}
	label := func(n int) {
		gh.SetIssue("acme/lib#1", func(i *fakegithub.Issue) { i.Labels = []string{fmt.Sprint(n)} })
	}
	label(0)
	h := startGitHub(t, gh)
	gh.Limit(budget, time.Hour, h.clock.now)
	other := h.watch(api.WatchSpec{Kind: "github.issue", Ref: "acme/lib#1", Target: "a", Interval: "20ms"})
	yes := true
	large := h.watchNoVerify(api.WatchSpec{Kind: "github.repo", Ref: "acme/app", Target: "a", Interval: "20ms", Policy: api.PolicySpec{EmitInitial: &yes}})

	loaded := func() bool { return len(h.events(large.Subject)) > 0 }
	// Two requests a pull request, with room for a window's own overhead.
	const most = 2*pulls/budget + 3
	for n := 1; !loaded(); n++ {
		if n > most {
			t.Fatalf("still loading after %d windows of %d requests, for %d pull requests", gh.Windows(), budget, pulls)
		}
		eventually(t, "the window to be spent, or the load to finish", func() bool {
			return loaded() || strings.Contains(h.get(large.ID).LastError, "rate limited")
		})
		if loaded() {
			break
		}
		if ev := h.events(large.Subject); len(ev) != 0 {
			t.Fatalf("a partial load was reported: %v", summaries(ev))
		}
		label(n)
		windows := gh.Windows()
		h.pass(61 * time.Minute)
		eventually(t, "the next window", func() bool { return gh.Windows() > windows })
		eventually(t, "a poll in it", func() bool { return loaded() || h.get(large.ID).LastPollAt.After(h.clock.now().Add(-time.Minute)) })
	}
	if gh.Windows() < 3 {
		t.Fatalf("loaded in %d windows, want at least 3 for the test to mean anything", gh.Windows())
	}
	if got := len(repoEvent(t, h.events(large.Subject)[0]).State.Reviews); got != pulls {
		t.Errorf("the first observation holds %d reviews, want all %d", got, pulls)
	}
	if ev := h.events(other.Subject); len(ev) == 0 {
		t.Error("the other watch never woke while the large one loaded")
	}
}
