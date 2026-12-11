package source

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/chhoumann/rouse/internal/transition"
)

// Ref names a GitHub pull request, issue or workflow run: owner/repo#number.
type Ref struct {
	Owner, Repo string
	Number      int64
}

func (r Ref) String() string { return fmt.Sprintf("%s/%s#%d", r.Owner, r.Repo, r.Number) }

var refPattern = regexp.MustCompile(`^([A-Za-z0-9_.-]+)/([A-Za-z0-9_.-]+)#([0-9]+)$`)

// ParseRef parses owner/repo#number.
func ParseRef(s string) (Ref, error) {
	m := refPattern.FindStringSubmatch(s)
	if m == nil {
		return Ref{}, fmt.Errorf("want owner/repo#number, got %q", s)
	}
	n, err := strconv.ParseInt(m[3], 10, 64)
	if err != nil {
		return Ref{}, err
	}
	return Ref{Owner: m[1], Repo: m[2], Number: n}, nil
}

// GitHub polls the GitHub REST API with conditional requests. 304 responses
// do not count against the rate limit, so an idle watch costs nothing.
type GitHub struct {
	BaseURL string
	Fetcher *Fetcher
	Token   *Token
}

// perPage is GitHub's maximum page size.
const perPage = 100

func (g *GitHub) header(ctx context.Context) http.Header {
	h := http.Header{}
	h.Set("Accept", "application/vnd.github+json")
	h.Set("X-GitHub-Api-Version", "2022-11-28")
	h.Set("User-Agent", "rouse")
	if tok := g.Token.Get(ctx); tok != "" {
		h.Set("Authorization", "Bearer "+tok)
	}
	return h
}

func (g *GitHub) repoURL(r Ref, format string, args ...any) string {
	return fmt.Sprintf("%s/repos/%s/%s/", strings.TrimSuffix(g.BaseURL, "/"), r.Owner, r.Repo) + fmt.Sprintf(format, args...)
}

// poll runs one conditional fetch session. It tracks whether anything
// changed and drops the token after a 401 so the next poll resolves a new one.
type poll struct {
	g      *GitHub
	ctx    context.Context
	cache  *Cache
	header http.Header
	fresh  bool
	err    error
}

func (g *GitHub) start(ctx context.Context, cache *Cache) *poll {
	return &poll{g: g, ctx: ctx, cache: cache, header: g.header(ctx)}
}

// object fetches one JSON document into out. After the first error every
// call is a no-op and p.err holds it.
func (p *poll) object(url string, out any) {
	if p.err != nil {
		return
	}
	body, fresh, err := p.g.Fetcher.Get(p.ctx, p.cache, url, p.header)
	if err == nil {
		err = transition.Decode(body, out)
	}
	p.note(fresh, err)
}

func (p *poll) list(url string) []any {
	if p.err != nil {
		return nil
	}
	items, fresh, err := p.g.Fetcher.GetPages(p.ctx, p.cache, url, p.header, perPage)
	p.note(fresh, err)
	return items
}

func (p *poll) note(fresh bool, err error) {
	p.fresh = p.fresh || fresh
	if err != nil {
		var se *StatusError
		if errors.As(err, &se) && se.Code == http.StatusUnauthorized {
			p.g.Token.Reset()
		}
		p.err = err
	}
}

func (p *poll) result(obs transition.Observation) (transition.Observation, bool, error) {
	if p.err != nil {
		return nil, false, p.err
	}
	return obs, p.fresh, nil
}

// PR observes a pull request:
//
//	state            open | closed | merged
//	head_sha         head commit
//	mergeable_state  GitHub's mergeable_state; "dirty" means a merge conflict
//	checks           check name -> pending | success | failure | action_required | ...
//	checks_state     rollup of checks: none | pending | success | failure | action_required
//	reviews          reviewer -> latest APPROVED | CHANGES_REQUESTED | DISMISSED | COMMENTED
//	comments         issue comments, review comments and review bodies
func (g *GitHub) PR(ctx context.Context, cache *Cache, r Ref) (transition.Observation, bool, error) {
	p := g.start(ctx, cache)
	pullURL := g.repoURL(r, "pulls/%d", r.Number)
	prevPull, hadPull := cache.load(pullURL)

	var pull struct {
		State          string `json:"state"`
		Merged         bool   `json:"merged"`
		MergeableState string `json:"mergeable_state"`
		Head           struct {
			SHA string `json:"sha"`
		} `json:"head"`
	}
	p.object(pullURL, &pull)
	if p.err == nil && pull.MergeableState == "unknown" && hadPull {
		// GitHub computes mergeability in the background and says "unknown"
		// meanwhile. Keep the last known value instead of waking on the
		// round trip through "unknown", and do not cache this response.
		var prev struct {
			MergeableState string `json:"mergeable_state"`
		}
		if transition.Decode(prevPull.body, &prev) == nil {
			pull.MergeableState = prev.MergeableState
		}
		cache.store(pullURL, prevPull)
	}

	sha := pull.Head.SHA
	var runs struct {
		CheckRuns []struct {
			Name       string `json:"name"`
			Status     string `json:"status"`
			Conclusion string `json:"conclusion"`
		} `json:"check_runs"`
	}
	var status struct {
		Statuses []struct {
			Context string `json:"context"`
			State   string `json:"state"`
		} `json:"statuses"`
	}
	var workflows struct {
		WorkflowRuns []struct {
			Name       string `json:"name"`
			Status     string `json:"status"`
			Conclusion string `json:"conclusion"`
		} `json:"workflow_runs"`
	}
	p.object(g.repoURL(r, "commits/%s/check-runs?per_page=%d", sha, perPage), &runs)
	p.object(g.repoURL(r, "commits/%s/status?per_page=%d", sha, perPage), &status)
	// Workflow runs from forks that wait for maintainer approval show up only
	// here, as conclusion action_required, before any check run exists.
	p.object(g.repoURL(r, "actions/runs?head_sha=%s&per_page=%d", sha, perPage), &workflows)

	checks := map[string]any{}
	add := func(name, state string) {
		if prev, ok := checks[name]; ok && rank(prev.(string)) >= rank(state) {
			return
		}
		checks[name] = state
	}
	for _, c := range runs.CheckRuns {
		add(c.Name, runState(c.Status, c.Conclusion))
	}
	for _, s := range status.Statuses {
		add(s.Context, s.State)
	}
	for _, w := range workflows.WorkflowRuns {
		add("workflow:"+w.Name, runState(w.Status, w.Conclusion))
	}

	reviews := p.list(g.repoURL(r, "pulls/%d/reviews", r.Number))
	comments := projectComments(p.list(g.repoURL(r, "issues/%d/comments", r.Number)), "comment")
	comments = append(comments, projectComments(p.list(g.repoURL(r, "pulls/%d/comments", r.Number)), "review_comment")...)
	reviewStates := map[string]any{}
	for _, rv := range reviews {
		login, state, body := str(rv, "user.login"), str(rv, "state"), str(rv, "body")
		if state == "PENDING" {
			continue
		}
		if state != "COMMENTED" || reviewStates[login] == nil {
			reviewStates[login] = state
		}
		if body != "" {
			comments = append(comments, map[string]any{"id": at(rv, "id"), "kind": "review", "author": login, "body": body})
		}
	}

	state := pull.State
	if pull.Merged {
		state = "merged"
	}
	return p.result(transition.Observation{
		"state":           state,
		"head_sha":        sha,
		"mergeable_state": pull.MergeableState,
		"checks":          checks,
		"checks_state":    rollup(checks),
		"reviews":         reviewStates,
		"comments":        comments,
	})
}

// Issue observes an issue: state, labels, assignees and comments.
func (g *GitHub) Issue(ctx context.Context, cache *Cache, r Ref) (transition.Observation, bool, error) {
	p := g.start(ctx, cache)
	var issue struct {
		State  string `json:"state"`
		Labels []struct {
			Name string `json:"name"`
		} `json:"labels"`
		Assignees []struct {
			Login string `json:"login"`
		} `json:"assignees"`
	}
	p.object(g.repoURL(r, "issues/%d", r.Number), &issue)
	comments := projectComments(p.list(g.repoURL(r, "issues/%d/comments", r.Number)), "comment")

	var labels, assignees []string
	for _, l := range issue.Labels {
		labels = append(labels, l.Name)
	}
	for _, a := range issue.Assignees {
		assignees = append(assignees, a.Login)
	}
	return p.result(transition.Observation{
		"state":     issue.State,
		"labels":    sortedAny(labels),
		"assignees": sortedAny(assignees),
		"comments":  comments,
	})
}

// Run observes a workflow run: status (pending | waiting | completed),
// conclusion and head_sha.
func (g *GitHub) Run(ctx context.Context, cache *Cache, r Ref) (transition.Observation, bool, error) {
	p := g.start(ctx, cache)
	var run struct {
		Status     string `json:"status"`
		Conclusion string `json:"conclusion"`
		HeadSHA    string `json:"head_sha"`
	}
	p.object(g.repoURL(r, "actions/runs/%d", r.Number), &run)
	status := run.Status
	if status != "completed" && status != "waiting" {
		status = "pending"
	}
	return p.result(transition.Observation{"status": status, "conclusion": run.Conclusion, "head_sha": run.HeadSHA})
}

// runState folds GitHub's in-flight statuses into "pending", so a check
// moving from queued to in_progress is not a change.
func runState(status, conclusion string) string {
	switch {
	case status == "completed" && conclusion != "":
		return conclusion
	case status == "waiting", status == "action_required":
		return status
	default:
		return "pending"
	}
}

// rank orders check states by how much they need attention.
func rank(state string) int {
	switch state {
	case "failure", "error", "timed_out", "cancelled", "startup_failure":
		return 4
	case "action_required":
		return 3
	case "pending", "waiting", "requested", "queued", "in_progress":
		return 2
	default: // success, neutral, skipped, stale
		return 1
	}
}

func rollup(checks map[string]any) string {
	if len(checks) == 0 {
		return "none"
	}
	worst := 0
	for _, s := range checks {
		worst = max(worst, rank(s.(string)))
	}
	return [...]string{1: "success", 2: "pending", 3: "action_required", 4: "failure"}[worst]
}

func projectComments(items []any, kind string) []any {
	out := make([]any, 0, len(items))
	for _, c := range items {
		item := map[string]any{"id": at(c, "id"), "kind": kind, "author": str(c, "user.login"), "body": str(c, "body")}
		if path := str(c, "path"); path != "" {
			item["path"] = path
		}
		out = append(out, item)
	}
	return out
}

func str(v any, path string) string {
	got, _ := transition.Lookup(v, path)
	s, _ := got.(string)
	return s
}

func at(v any, path string) any {
	got, _ := transition.Lookup(v, path)
	return got
}

func sortedAny(list []string) []any {
	slices.Sort(list)
	out := make([]any, len(list))
	for i, s := range list {
		out[i] = s
	}
	return out
}

// Token resolves a GitHub token from GITHUB_TOKEN, GH_TOKEN, or `gh auth
// token`, so fork PRs work with plain user auth. It caches the result until
// Reset.
type Token struct {
	mu       sync.Mutex
	token    string
	resolved bool
}

// Get returns the token, or "" to poll unauthenticated.
func (t *Token) Get(ctx context.Context) string {
	t.mu.Lock()
	defer t.mu.Unlock()
	if !t.resolved {
		t.token, t.resolved = resolveToken(ctx), true
	}
	return t.token
}

// Reset forgets the cached token.
func (t *Token) Reset() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.resolved = false
}

func resolveToken(ctx context.Context) string {
	for _, name := range []string{"GITHUB_TOKEN", "GH_TOKEN"} {
		if v := os.Getenv(name); v != "" {
			return v
		}
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	out, err := exec.CommandContext(ctx, "gh", "auth", "token").Output()
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(out))
}
