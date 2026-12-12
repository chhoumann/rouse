package source

import (
	"cmp"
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
// do not count against the rate limit, so an idle watch costs nothing. A
// rate limit pauses every watch that shares it.
type GitHub struct {
	BaseURL string
	Fetcher *Fetcher
	Token   *Token

	mu       sync.Mutex
	cooldown time.Time
	strikes  int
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

// limit pauses every watch until GitHub's rate limit lifts. Without a time
// from GitHub, its docs say to wait at least a minute and back off
// exponentially. The wait stops doubling at an hour, the primary rate limit
// window.
func (g *GitHub) limit(rl *RateLimitError) *RateLimitError {
	g.mu.Lock()
	defer g.mu.Unlock()
	until := rl.Until
	if until.IsZero() {
		g.strikes++
		until = g.Fetcher.Now().Add(min(time.Minute<<min(g.strikes-1, 6), time.Hour))
	}
	if until.After(g.cooldown) {
		g.cooldown = until
	}
	return &RateLimitError{Until: g.cooldown}
}

// poll runs one conditional fetch session. After the first error every
// fetch is a no-op and err holds it.
type poll struct {
	g      *GitHub
	ctx    context.Context
	cache  *Cache
	header http.Header
	fresh  bool
	err    error
}

func (g *GitHub) start(ctx context.Context, cache *Cache) *poll {
	p := &poll{g: g, ctx: ctx, cache: cache}
	g.mu.Lock()
	until := g.cooldown
	g.mu.Unlock()
	if g.Fetcher.Now().Before(until) {
		p.err = &RateLimitError{Until: until}
		return p
	}
	p.header = g.header(ctx)
	return p
}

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

// list fetches every page of url. key names the array in an object page.
func (p *poll) list(url, key string) []any {
	if p.err != nil {
		return nil
	}
	items, fresh, err := p.g.Fetcher.GetPages(p.ctx, p.cache, url, p.header, perPage, key)
	p.note(fresh, err)
	return items
}

// note drops the token after a 401, so the next poll resolves a new one.
func (p *poll) note(fresh bool, err error) {
	p.fresh = p.fresh || fresh
	if err == nil {
		return
	}
	var rl *RateLimitError
	var se *StatusError
	switch {
	case errors.As(err, &rl):
		err = p.g.limit(rl)
	case errors.As(err, &se) && se.Code == http.StatusUnauthorized:
		p.g.Token.Reset()
	}
	p.err = err
}

func (p *poll) result(obs transition.Observation) (transition.Observation, bool, error) {
	if p.err != nil {
		return nil, false, p.err
	}
	p.g.mu.Lock()
	p.g.strikes = 0
	p.g.mu.Unlock()
	return obs, p.fresh, nil
}

// PR observes a pull request:
//
//	state            open | closed | merged
//	head_sha         head commit
//	mergeable_state  GitHub's mergeable_state; "dirty" means a merge conflict, "unknown" that GitHub is computing it
//	checks           check name -> pending | success | failure | action_required | ...
//	reviews          reviewer -> latest APPROVED | CHANGES_REQUESTED | DISMISSED
//	comments         issue comments, review comments and review bodies; a COMMENTED review counts only here
func (g *GitHub) PR(ctx context.Context, cache *Cache, r Ref) (transition.Observation, bool, error) {
	p := g.start(ctx, cache)
	var pull struct {
		State          string `json:"state"`
		Merged         bool   `json:"merged"`
		MergeableState string `json:"mergeable_state"`
		Head           struct {
			SHA string `json:"sha"`
		} `json:"head"`
	}
	p.object(g.repoURL(r, "pulls/%d", r.Number), &pull)
	sha := pull.Head.SHA
	runs := p.list(g.repoURL(r, "commits/%s/check-runs", sha), "check_runs")
	statuses := p.list(g.repoURL(r, "commits/%s/status", sha), "statuses")
	// Workflow runs from forks that wait for maintainer approval show up only
	// here, as conclusion action_required, before any check run exists.
	workflows := p.list(g.repoURL(r, "actions/runs?head_sha=%s", sha), "workflow_runs")

	checks := map[string]any{}
	add := func(name, state string) {
		if prev, ok := checks[name]; ok && rank(prev.(string)) >= rank(state) {
			return
		}
		checks[name] = state
	}
	for _, c := range runs {
		add(str(c, "name"), runState(str(c, "status"), str(c, "conclusion")))
	}
	for _, s := range statuses {
		add(str(s, "context"), str(s, "state"))
	}
	for _, w := range latestRuns(workflows) {
		add("workflow:"+str(w, "name"), runState(str(w, "status"), str(w, "conclusion")))
	}

	reviews := p.list(g.repoURL(r, "pulls/%d/reviews", r.Number), "")
	comments := projectComments(p.list(g.repoURL(r, "issues/%d/comments", r.Number), ""), "comment")
	comments = append(comments, projectComments(p.list(g.repoURL(r, "pulls/%d/comments", r.Number), ""), "review_comment")...)
	reviewStates := map[string]any{}
	for _, rv := range reviews {
		login, state, body := str(rv, "user.login"), str(rv, "state"), str(rv, "body")
		switch state {
		case "PENDING":
			continue
		case "APPROVED", "CHANGES_REQUESTED", "DISMISSED":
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
		"reviews":         reviewStates,
		"comments":        comments,
	})
}

// latestRuns keeps the newest run of each workflow, so a re-run that passed
// replaces the failed run before it.
func latestRuns(runs []any) []any {
	newest := map[string]any{}
	for _, run := range runs {
		id := transition.String(at(run, "workflow_id"))
		if cur, ok := newest[id]; !ok || newer(run, cur) {
			newest[id] = run
		}
	}
	out := make([]any, 0, len(newest))
	for _, run := range newest {
		out = append(out, run)
	}
	return out
}

func newer(a, b any) bool {
	if an, bn := num(a, "run_number"), num(b, "run_number"); an != bn {
		return an > bn
	}
	return num(a, "run_attempt") > num(b, "run_attempt")
}

func num(v any, path string) int64 {
	n, _ := strconv.ParseInt(transition.String(at(v, path)), 10, 64)
	return n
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
	comments := projectComments(p.list(g.repoURL(r, "issues/%d/comments", r.Number), ""), "comment")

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

// Run observes a workflow run: status (pending | waiting | action_required |
// completed), conclusion and head_sha.
func (g *GitHub) Run(ctx context.Context, cache *Cache, r Ref) (transition.Observation, bool, error) {
	p := g.start(ctx, cache)
	var run struct {
		Status     string `json:"status"`
		Conclusion string `json:"conclusion"`
		HeadSHA    string `json:"head_sha"`
	}
	p.object(g.repoURL(r, "actions/runs/%d", r.Number), &run)
	return p.result(transition.Observation{"status": runStatus(run.Status), "conclusion": run.Conclusion, "head_sha": run.HeadSHA})
}

// runStatus folds GitHub's in-flight statuses into "pending", so a run
// moving from queued to in_progress is not a change.
func runStatus(status string) string {
	switch status {
	case "completed", "waiting", "action_required":
		return status
	}
	return "pending"
}

func runState(status, conclusion string) string {
	if s := runStatus(status); s != "completed" {
		return s
	}
	return cmp.Or(conclusion, "pending")
}

func rank(state string) int {
	switch state {
	case "failure", "error", "timed_out", "cancelled", "startup_failure":
		return 4
	case "action_required":
		return 3
	case "pending", "waiting", "requested", "queued", "in_progress":
		return 2
	default:
		return 1
	}
}

// ChecksState rolls a PR's checks up into none, pending, success, failure or
// action_required, the worst state among them.
func ChecksState(checks map[string]any) string {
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
// token`, and caches it until Reset. After a miss it looks again at most once
// per default poll interval, so a later login is picked up without running gh
// on every poll.
type Token struct {
	mu      sync.Mutex
	token   string
	retryAt time.Time
}

const tokenRetry = time.Minute

// Get returns the token, or "" to poll unauthenticated.
func (t *Token) Get(ctx context.Context) string {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.token == "" && !time.Now().Before(t.retryAt) {
		if t.token = resolveToken(ctx); t.token == "" {
			t.retryAt = time.Now().Add(tokenRetry)
		}
	}
	return t.token
}

func (t *Token) Reset() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.token, t.retryAt = "", time.Time{}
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
