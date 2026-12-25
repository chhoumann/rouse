package daemon

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/chhoumann/rouse/internal/api"
	"github.com/chhoumann/rouse/internal/fakegithub"
	"github.com/chhoumann/rouse/internal/store"
	"github.com/chhoumann/rouse/internal/transition"
)

// busyRepo is the repository testdata/repo_v050.json was taken from: 60 open
// pull requests, each with an approval, and a dismissed review on every fifth,
// so v0.5.0 read the reviews of 25, dated 20 and covered 15 with its floor. Its
// 130 comments span two pages.
func busyRepo(gh *fakegithub.Server) {
	gh.SetRepo("acme/app", func(*fakegithub.Repo) {})
	for n := 1; n <= 60; n++ {
		gh.SetPR(fmt.Sprintf("acme/app#%d", n), func(p *fakegithub.PR) {
			p.Title, p.User, p.HeadSHA = fmt.Sprintf("change %d", n), "alice", "s"
			p.Reviews = []fakegithub.Comment{{ID: int64(10 * n), User: "bob", State: "APPROVED", Body: "ship <it>"}}
			if n%5 == 0 {
				p.Reviews = append(p.Reviews, fakegithub.Comment{ID: int64(10*n + 1), User: "carol", State: "DISMISSED", Body: "no"})
			}
		})
	}
	gh.SetIssue("acme/app#100", func(i *fakegithub.Issue) {
		i.Title, i.User = "tracking", "alice"
		for id := range int64(130) {
			i.Comments = append(i.Comments, fakegithub.Comment{ID: 1000 + id, User: "alice", Body: "note"})
		}
	})
}

type storedRepo struct {
	Cursor   json.RawMessage     `json:"cursor"`
	Snapshot transition.Snapshot `json:"snapshot"`
}

// repoV050 is what v0.5.0 stored for busyRepo.
func repoV050(t *testing.T) (old storedRepo) {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("testdata", "repo_v050.json"))
	if err != nil {
		t.Fatal(err)
	}
	if err := transition.Decode(raw, &old); err != nil {
		t.Fatal(err)
	}
	return old
}

// upgrade serves gh's acme/app as the watch "repo" from a database that holds old.
func upgrade(t *testing.T, gh *fakegithub.Server, old storedRepo) *harness {
	t.Helper()
	dir := t.TempDir()
	s, err := store.Open(filepath.Join(dir, "rouse.db"))
	if err != nil {
		t.Fatal(err)
	}
	spec := api.WatchSpec{ID: "repo", Kind: "github.repo", Ref: "acme/app", Target: "a", Interval: "20ms"}
	specRaw, _ := json.Marshal(spec)
	now := time.Now().UTC()
	if _, _, err := s.InsertWatchWithBaseline(context.Background(), store.Watch{
		ID: "repo", Subject: "github.repo:acme/app", ResetKey: "acme/app",
		Spec: specRaw, Origin: store.OriginConfig, Interval: 20 * time.Millisecond, CreatedAt: now,
	}, now, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Apply(context.Background(), now, store.Batch{Updates: []store.Update{{
		Stream: store.WatchStream("repo"), Subject: "github.repo:acme/app", WatchID: "repo", Cursor: old.Cursor,
		Eval: func(transition.Snapshot) (transition.Snapshot, *transition.Transition, error) {
			return old.Snapshot, nil, nil
		},
	}}}); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	return startIn(t, dir, fmt.Sprintf(`
github_api_url: %s
targets:
  a: {type: exec, command: ["true"]}
watches:
  - {id: repo, kind: github.repo, ref: acme/app, target: a, interval: 20ms}
`, gh.URL), quiet())
}

// A database v0.5.0 left behind loads without a wake, though this version reads
// the reviews of every pull request, spells review identities differently and
// keeps more comments. News after the upgrade still wakes, also on a pull
// request v0.5.0 never read.
func TestRepoUpgradeFromV050StaysQuiet(t *testing.T) {
	t.Parallel()
	old := repoV050(t)
	gh := fakegithub.New()
	defer gh.Close()
	busyRepo(gh)
	h := upgrade(t, gh, old)
	subject := "github.repo:acme/app"
	h.polled("repo")
	h.polled("repo")
	if ev := h.events(subject); len(ev) != 0 {
		t.Fatalf("the upgrade woke the watch: %v", summaries(ev))
	}
	cur, err := h.d.store.Cursor(context.Background(), store.WatchStream("repo"))
	if err != nil || strings.Contains(string(cur), "window_floor") || !strings.Contains(string(cur), `"seen"`) {
		t.Fatalf("cursor after the upgrade = %.200s, err %v; want it rewritten", cur, err)
	}

	gh.SetPR("acme/app#1", func(p *fakegithub.PR) {
		p.Reviews = append(p.Reviews, fakegithub.Comment{ID: 5000, User: "dave", State: "CHANGES_REQUESTED"})
	})
	h.polled("repo")
	events := h.events(subject)
	wantEvents(t, events, "noisy: github.repo:acme/app: reviews changed (noisy wake 1)")
	before, after := len(old.Snapshot.Fields["reviews"].([]any)), repoEvent(t, events[0]).State.Reviews
	if len(after) != before+1 || after[0].ID.String() != "5000" {
		t.Fatalf("reviews went from %d to %d, newest %+v; want only dave's added", before, len(after), after[0])
	}
}

// v0.5.0 kept the 20 newest comments of both lists together, so the newest
// review comment, at its mark, may be in no snapshot. It is still old after an
// upgrade. An edit to a comment the snapshot has counts, and so does a newer one.
func TestRepoUpgradeKnowsTheCommentsAtItsMarks(t *testing.T) {
	t.Parallel()
	gh := fakegithub.New()
	defer gh.Close()
	busyRepo(gh)
	gh.SetPR("acme/app#60", func(p *fakegithub.PR) {
		p.ReviewComments = []fakegithub.Comment{{ID: 1, User: "bob", Body: "nit"}}
	})
	old := repoV050(t)
	var cursor map[string]any
	if err := transition.Decode(old.Cursor, &cursor); err != nil {
		t.Fatal(err)
	}
	cursor["review_comment_mark"] = "2023-11-14T22:13:21Z"
	var err error
	if old.Cursor, err = json.Marshal(cursor); err != nil {
		t.Fatal(err)
	}
	h := upgrade(t, gh, old)
	subject := "github.repo:acme/app"
	h.polled("repo")
	h.polled("repo")
	if ev := h.events(subject); len(ev) != 0 {
		t.Fatalf("the upgrade woke the watch: %v", summaries(ev))
	}
	gh.SetPR("acme/app#60", func(p *fakegithub.PR) {
		p.ReviewComments = append(p.ReviewComments, fakegithub.Comment{ID: 2, User: "carol", Body: "typo"})
	})
	h.polled("repo")
	wantEvents(t, h.events(subject), "noisy: "+subject+": comments changed (#60 by carol) (noisy wake 1)")
}

// A stored comment edited while the upgrade had rouse down is up to date after.
func TestRepoUpgradeSeesAnEditToAStoredComment(t *testing.T) {
	t.Parallel()
	gh := fakegithub.New()
	defer gh.Close()
	busyRepo(gh)
	gh.SetIssue("acme/app#100", func(i *fakegithub.Issue) {
		i.Comments[125].Body = "edited"
		i.Comments[50].Body = "edited, but not in the snapshot"
	})
	h := upgrade(t, gh, repoV050(t))
	h.polled("repo")
	h.polled("repo")
	events := h.events("github.repo:acme/app")
	wantEvents(t, events, "noisy: github.repo:acme/app: comments changed (#100 by alice) (noisy wake 1)")
	var edited []string
	comments := repoEvent(t, events[0]).State.Comments
	for _, c := range comments {
		if c.Body != "note" {
			edited = append(edited, c.ID.String()+": "+c.Body)
		}
	}
	if len(comments) != 20 || strings.Join(edited, " | ") != "1125: edited" {
		t.Fatalf("%d comments, edited %q; want the stored 20 with 1125 edited", len(comments), edited)
	}
}
