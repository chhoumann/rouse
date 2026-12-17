package source

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/chhoumann/rouse/internal/transition"
)

// Ref names a GitHub repository, owner/repo, or a pull request, issue or
// workflow run in one, owner/repo#number. Number 0 means the repository.
type Ref struct {
	Owner, Repo string
	Number      int64
}

func (r Ref) String() string {
	if r.Number == 0 {
		return r.Owner + "/" + r.Repo
	}
	return fmt.Sprintf("%s/%s#%d", r.Owner, r.Repo, r.Number)
}

var (
	repoPattern = regexp.MustCompile(`^([A-Za-z0-9_.-]+)/([A-Za-z0-9_.-]+)$`)
	refPattern  = regexp.MustCompile(`^([A-Za-z0-9_.-]+)/([A-Za-z0-9_.-]+)#([0-9]+)$`)
)

// ParseRepo parses owner/repo.
func ParseRepo(s string) (Ref, error) {
	m := repoPattern.FindStringSubmatch(s)
	if m == nil || dots(m[1]) || dots(m[2]) {
		return Ref{}, fmt.Errorf("want owner/repo, got %q", s)
	}
	return Ref{Owner: m[1], Repo: m[2]}, nil
}

// ParseRef parses owner/repo#number. GitHub numbers start at 1.
func ParseRef(s string) (Ref, error) {
	m := refPattern.FindStringSubmatch(s)
	if m == nil || dots(m[1]) || dots(m[2]) {
		return Ref{}, fmt.Errorf("want owner/repo#number, got %q", s)
	}
	n, err := strconv.ParseInt(m[3], 10, 64)
	if err != nil || n == 0 {
		return Ref{}, fmt.Errorf("want owner/repo#number, got %q", s)
	}
	return Ref{Owner: m[1], Repo: m[2], Number: n}, nil
}

// dots reports a path segment that would climb out of /repos/owner/repo.
func dots(segment string) bool { return segment == "." || segment == ".." }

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
	return fmt.Sprintf("%s/repos/%s/%s", strings.TrimSuffix(g.BaseURL, "/"), r.Owner, r.Repo) + fmt.Sprintf(format, args...)
}

// limit pauses every watch until GitHub's rate limit lifts. Without a time
// from GitHub, its docs say to wait at least a minute and back off
// exponentially. The wait stops doubling at an hour, the primary rate limit
// window. Concurrent hits during an active cooldown share one strike.
func (g *GitHub) limit(rl *RateLimitError) *RateLimitError {
	g.mu.Lock()
	defer g.mu.Unlock()
	now := g.Fetcher.Now()
	until := rl.Until
	if until.IsZero() {
		if now.Before(g.cooldown) {
			return &RateLimitError{Until: g.cooldown}
		}
		g.strikes++
		until = now.Add(min(time.Minute<<min(g.strikes-1, 6), time.Hour))
	}
	if until.After(g.cooldown) {
		g.cooldown = until
	}
	return &RateLimitError{Until: g.cooldown}
}

// poll runs one conditional fetch session. It is safe for concurrent use by
// goroutines within a single poll; after the first error sibling requests are
// cancelled and subsequent fetches are no-ops.
type poll struct {
	g      *GitHub
	ctx    context.Context
	cancel context.CancelFunc
	cache  *Cache
	header http.Header

	mu    sync.Mutex
	fresh bool
	err   error
}

func (g *GitHub) start(ctx context.Context, cache *Cache) *poll {
	pctx, cancel := context.WithCancel(ctx)
	p := &poll{g: g, ctx: pctx, cancel: cancel, cache: cache}
	g.mu.Lock()
	until := g.cooldown
	g.mu.Unlock()
	if g.Fetcher.Now().Before(until) {
		p.err = &RateLimitError{Until: until}
		cancel()
		return p
	}
	p.header = g.header(pctx)
	return p
}

func (p *poll) failed() bool {
	p.mu.Lock()
	failed := p.err != nil
	p.mu.Unlock()
	return failed
}

func (p *poll) object(url string, out any) {
	if p.failed() {
		return
	}
	body, fresh, err := p.g.Fetcher.Get(p.ctx, p.cache, url, p.header)
	if err == nil {
		err = transition.Decode(body, out)
	}
	p.note(fresh, err)
}

// optional is object for a resource that may be missing: a 404 leaves out
// as it was, is not an error, does not cancel sibling requests, and reports
// false.
func (p *poll) optional(url string, out any) bool {
	if p.failed() {
		return false
	}
	body, fresh, err := p.g.Fetcher.Get(p.ctx, p.cache, url, p.header)
	if isNotFound(err) {
		p.noteNotFound(url)
		return false
	}
	if err == nil {
		err = transition.Decode(body, out)
	}
	p.note(fresh, err)
	return err == nil
}

// optionalList is list for a resource that may be missing: a 404 on page 1 is
// not an error and returns nil. A 404 on a later page fails the poll and
// leaves page 1's cache entry intact.
func (p *poll) optionalList(url, key string) []any {
	if p.failed() {
		return nil
	}
	batch, fresh, err := p.g.Fetcher.getPage(p.ctx, p.cache, url, p.header, perPage, 1, key)
	if isNotFound(err) {
		p.noteNotFound(pageURL(url, perPage, 1))
		return nil
	}
	p.note(fresh, err)
	if err != nil {
		return nil
	}
	items := batch
	for page := 2; len(batch) >= perPage && !p.failed(); page++ {
		batch, fresh, err = p.g.Fetcher.getPage(p.ctx, p.cache, url, p.header, perPage, page, key)
		p.note(fresh, err)
		if err != nil {
			return nil
		}
		items = append(items, batch...)
	}
	return items
}

func isNotFound(err error) bool {
	var se *StatusError
	return errors.As(err, &se) && se.Code == http.StatusNotFound
}

func (p *poll) noteNotFound(url string) {
	prev, cached := p.cache.load(url)
	p.cache.store(url, entry{notFound: true})
	if !cached || !prev.notFound {
		p.note(true, nil)
	}
}

// list fetches every page of url. key names the array in an object page.
func (p *poll) list(url, key string) []any {
	if p.failed() {
		return nil
	}
	items, fresh, err := p.g.Fetcher.GetPages(p.ctx, p.cache, url, p.header, perPage, key)
	p.note(fresh, err)
	return items
}

// since fetches a list sorted newest first by the time at path, a page at a
// time, until a page reaches past mark (the newest timestamp read by the last
// poll). So a burst longer than a page between two polls hides nothing, even
// one within the second GitHub dates that item to, and a quiet list costs one
// request. A first poll (polled == false) reads one page.
func (p *poll) since(url, path string, polled bool, mark string) ([]any, string) {
	var items []any
	for page := 1; !p.failed(); page++ {
		var batch []any
		p.object(pageURL(url, perPage, page), &batch)
		if p.failed() {
			return nil, ""
		}
		items = append(items, batch...)
		if !polled || len(batch) < perPage || str(batch[len(batch)-1], path) < mark {
			break
		}
	}
	nextMark := ""
	if len(items) > 0 {
		nextMark = str(items[0], path)
	}
	return items, nextMark
}

// forEach runs fn(0)..fn(n-1) with at most limit concurrent goroutines,
// stopping dispatch early if the poll fails or ctx is cancelled.
func (p *poll) forEach(limit, n int, fn func(i int)) {
	if n <= 0 || p.failed() {
		return
	}
	workers := min(limit, n)
	var idx atomic.Int64
	var wg sync.WaitGroup
	wg.Add(workers)
	for range workers {
		go func() {
			defer wg.Done()
			for {
				if p.failed() || p.ctx.Err() != nil {
					return
				}
				i := int(idx.Add(1) - 1)
				if i >= n {
					return
				}
				fn(i)
			}
		}()
	}
	wg.Wait()
}

func (p *poll) runBounded(limit int, tasks ...func()) {
	p.forEach(limit, len(tasks), func(i int) { tasks[i]() })
}

// note drops the token after a 401, so the next poll resolves a new one.
// On the first error, it cancels sibling requests and prefers propagating a
// RateLimitError over a secondary cancellation error.
func (p *poll) note(fresh bool, err error) {
	if err == nil {
		if fresh {
			p.mu.Lock()
			p.fresh = true
			p.mu.Unlock()
		}
		return
	}
	var rl *RateLimitError
	var se *StatusError
	isRL := errors.As(err, &rl)
	switch {
	case isRL:
		err = p.g.limit(rl)
	case errors.As(err, &se) && se.Code == http.StatusUnauthorized:
		p.g.Token.Reset()
	}
	p.mu.Lock()
	p.fresh = p.fresh || fresh
	first := p.err == nil
	if first || (isRL && !errors.As(p.err, new(*RateLimitError))) {
		p.err = err
	}
	p.mu.Unlock()
	if first {
		p.cancel()
	}
}

func (p *poll) result(obs transition.Observation) (transition.Observation, bool, error) {
	p.cancel()
	p.mu.Lock()
	err, fresh := p.err, p.fresh
	p.mu.Unlock()
	if err != nil {
		return nil, false, err
	}
	p.g.mu.Lock()
	p.g.strikes = 0
	p.g.mu.Unlock()
	return obs, fresh, nil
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
	defer p.cancel()
	var pull struct {
		State          string `json:"state"`
		Merged         bool   `json:"merged"`
		MergeableState string `json:"mergeable_state"`
		Head           struct {
			SHA string `json:"sha"`
		} `json:"head"`
	}
	p.object(g.repoURL(r, "/pulls/%d", r.Number), &pull)
	sha := pull.Head.SHA
	runs := p.list(g.repoURL(r, "/commits/%s/check-runs", sha), "check_runs")
	statuses := p.list(g.repoURL(r, "/commits/%s/status", sha), "statuses")
	// Workflow runs from forks that wait for maintainer approval show up only
	// here, as conclusion action_required, before any check run exists. With
	// Actions disabled, this endpoint answers 404.
	workflows := p.optionalList(g.repoURL(r, "/actions/runs?head_sha=%s", sha), "workflow_runs")

	checks := map[string]any{}
	for _, c := range runs {
		addState(checks, str(c, "name"), runState(str(c, "status"), str(c, "conclusion")))
	}
	for _, s := range statuses {
		addState(checks, str(s, "context"), str(s, "state"))
	}
	addWorkflows(checks, workflows)

	reviews := p.list(g.repoURL(r, "/pulls/%d/reviews", r.Number), "")
	comments := projectComments(p.list(g.repoURL(r, "/issues/%d/comments", r.Number), ""), "comment")
	comments = append(comments, projectComments(p.list(g.repoURL(r, "/pulls/%d/comments", r.Number), ""), "review_comment")...)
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

// addState sets states[name], keeping the worse state when two checks share
// a name.
func addState(states map[string]any, name, state string) {
	if prev, ok := states[name]; ok && rank(prev.(string)) >= rank(state) {
		return
	}
	states[name] = state
}

// addWorkflows adds the newest run of each workflow as workflow:<name>.
func addWorkflows(states map[string]any, runs []any) {
	for _, w := range latestRuns(runs) {
		addState(states, "workflow:"+str(w, "name"), runState(str(w, "status"), str(w, "conclusion")))
	}
}

// latestRuns keeps the newest run of each workflow, so a re-run that passed
// replaces the failed run before it, in workflow order.
func latestRuns(runs []any) []any {
	newest := map[string]any{}
	for _, run := range runs {
		id := transition.String(at(run, "workflow_id"))
		if cur, ok := newest[id]; !ok || newer(run, cur) {
			newest[id] = run
		}
	}
	out := slices.AppendSeq([]any{}, maps.Values(newest))
	slices.SortFunc(out, func(a, b any) int { return cmp.Compare(num(a, "workflow_id"), num(b, "workflow_id")) })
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
	defer p.cancel()
	var issue struct {
		State  string `json:"state"`
		Labels []struct {
			Name string `json:"name"`
		} `json:"labels"`
		Assignees []struct {
			Login string `json:"login"`
		} `json:"assignees"`
	}
	p.object(g.repoURL(r, "/issues/%d", r.Number), &issue)
	comments := projectComments(p.list(g.repoURL(r, "/issues/%d/comments", r.Number), ""), "comment")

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

// reviewedPRs bounds the review requests of one repository poll. GitHub
// lists reviews only per pull request, and its secondary rate limit allows
// 900 REST requests a minute. At 25, a poll of a repository whose lists fit
// one page sends 32 requests, so about 25 repository watches fit that limit
// at the 60s default interval. A review moves its pull request to the front,
// so a new one is read unless 25 other pull requests changed since the last
// poll. Any other change, such as a comment, moves a pull request to the
// front too, so a poll reports only the reviews the last poll did not read:
// new, edited or dismissed ones, and on a pull request new to the window,
// ones submitted since the last poll read it.
const (
	reviewedPRs        = 25
	repoConcurrency    = 5
	maxRepoCursorBytes = 1900
	maxOutOfWindowPRs  = 20
)

// RepoCursor holds the compact, durable poll state for a github.repo watch.
// Persisted atomically alongside the watch snapshot, it keeps restart behavior
// exact (no false review wakes, no dropped >100-comment bursts) while leaving
// source.Cache strictly an ephemeral HTTP validator cache.
type RepoCursor struct {
	Polled            bool                     `json:"polled,omitempty"`
	CommentMark       string                   `json:"comment_mark,omitempty"`
	ReviewCommentMark string                   `json:"review_comment_mark,omitempty"`
	WindowFloor       string                   `json:"window_floor,omitempty"`
	PRUpdatedAt       map[int64]string         `json:"pr_updated_at,omitempty"`
	WindowReviews     map[int64]PRReviewCursor `json:"window_reviews,omitempty"`
}

// PRReviewCursor records seen review state for one pull request in the 25-PR
// review window. Exact mode stores Seen (short hashes of each projected
// review). When many reviews would push the cursor past the size budget,
// compact mode stores Digest + MaxAt instead so quiet restarts stay exact
// while bounding cursor size under 2 KiB.
type PRReviewCursor struct {
	Digest string   `json:"d,omitempty"`
	Seen   []string `json:"s,omitempty"`
	MaxAt  string   `json:"m,omitempty"`
}

// Repo observes a repository:
//
//	issues     #number -> {title, author, labels} of each open issue
//	prs        #number -> {title, author, draft, head_sha, labels} of each open pull request
//	comments   issue and pull request comments and review comments, newest first, back to the newest the last poll read
//	reviews    reviews submitted or changed since the last poll on the 25 most recently updated open pull requests
//	workflows  workflow:<name> -> state of its newest run on the default branch or for a release, or "unknown"
//
// A workflow reads "unknown" when its newest run has not settled, or when a
// full page of runs may have pushed its newest run off. GitHub lists a
// re-run in place of the run it repeats, so the run before is no news about
// the result the re-run replaces. The caller keeps the workflow's last
// state instead.
//
// No issue or pull request entry changes when someone comments, so a comment
// an ignore filter drops moves nothing. Every request is conditional, so a
// quiet repository costs no rate limit.
func (g *GitHub) Repo(ctx context.Context, cache *Cache, cursor RepoCursor, r Ref) (transition.Observation, RepoCursor, bool, error) {
	p := g.start(ctx, cache)
	defer p.cancel()

	var (
		openIssues, pulls             []any
		issueComments, reviewComments []any
		nextCommentMark               string
		nextReviewCommentMark         string
		onDefault, releases           struct {
			Runs []any `json:"workflow_runs"`
		}
		workflowList []any
	)

	// Phase 1: fetch independent repository endpoints with bounded concurrency.
	p.runBounded(repoConcurrency,
		func() {
			var repo struct {
				DefaultBranch string `json:"default_branch"`
			}
			p.object(g.repoURL(r, ""), &repo)
			if p.failed() {
				return
			}
			// Server-side filters keep the page to default branch and release runs,
			// so a busy pull request queue cannot push them off it. A pull request
			// from a fork's branch of the same name is not the default branch, and
			// GitHub's own jobs, such as Dependabot updates and Pages builds, run as
			// dynamic events named per job. With Actions disabled, both lists answer 404.
			if p.optional(g.repoURL(r, "/actions/runs?exclude_pull_requests=true&branch=%s&per_page=%d", url.QueryEscape(repo.DefaultBranch), perPage), &onDefault) {
				p.object(g.repoURL(r, "/actions/runs?exclude_pull_requests=true&event=release&per_page=%d", perPage), &releases)
			}
			if !p.failed() && (len(onDefault.Runs) == perPage || len(releases.Runs) == perPage) {
				workflowList = p.list(g.repoURL(r, "/actions/workflows"), "workflows")
			}
		},
		func() {
			openIssues = p.list(g.repoURL(r, "/issues?state=open"), "")
		},
		func() {
			pulls = p.list(g.repoURL(r, "/pulls?state=open"), "")
		},
		func() {
			issueComments, nextCommentMark = p.since(g.repoURL(r, "/issues/comments?sort=created&direction=desc"), "created_at", cursor.Polled, cursor.CommentMark)
		},
		func() {
			reviewComments, nextReviewCommentMark = p.since(g.repoURL(r, "/pulls/comments?sort=created&direction=desc"), "created_at", cursor.Polled, cursor.ReviewCommentMark)
		},
	)
	if p.failed() {
		obs, fresh, err := p.result(nil)
		return obs, RepoCursor{}, fresh, err
	}

	issues := map[string]any{}
	for _, it := range openIssues {
		if at(it, "pull_request") != nil {
			continue // GitHub lists pull requests as issues too
		}
		issues["#"+transition.String(at(it, "number"))] = map[string]any{
			"title": str(it, "title"), "author": str(it, "user.login"), "labels": labelNames(it),
		}
	}
	prs := map[string]any{}
	for _, pr := range pulls {
		prs["#"+transition.String(at(pr, "number"))] = map[string]any{
			"title": str(pr, "title"), "author": str(pr, "user.login"), "draft": at(pr, "draft") == true,
			"head_sha": str(pr, "head.sha"), "labels": labelNames(pr),
		}
	}
	comments := append(repoComments(issueComments, "comment", "issue_url"), repoComments(reviewComments, "review_comment", "pull_request_url")...)

	active := slices.Clone(pulls)
	slices.SortFunc(active, func(a, b any) int {
		return cmp.Or(strings.Compare(str(b, "updated_at"), str(a, "updated_at")), cmp.Compare(num(b, "number"), num(a, "number")))
	})
	window := active[:min(len(active), reviewedPRs)]

	// Phase 2: fetch per-PR review lists with bounded concurrency into pre-sized
	// slots so output ordering is deterministic regardless of completion order.
	prReviews := make([][]any, len(window))
	p.forEach(repoConcurrency, len(window), func(i int) {
		n := num(window[i], "number")
		prReviews[i] = p.list(g.repoURL(r, "/pulls/%d/reviews", n), "")
	})
	if p.failed() {
		obs, fresh, err := p.result(nil)
		return obs, RepoCursor{}, fresh, err
	}

	type prSummary struct {
		digest, maxAt string
	}
	summaries := make(map[int64]prSummary, len(window))
	nextWindow := make(map[int64]PRReviewCursor, len(window))
	reviews := []any{}
	for i, pr := range window {
		n := num(pr, "number")
		prevPR, inWindow := cursor.WindowReviews[n]

		type projReview struct {
			item        map[string]any
			hash        string
			state       string
			submittedAt string
		}
		var projected []projReview
		var hashes []string
		maxAt := ""
		for _, rv := range prReviews[i] {
			state, body := str(rv, "state"), str(rv, "body")
			// An empty COMMENTED review only holds review comments, which comments has.
			if state == "PENDING" || (state == "COMMENTED" && body == "") {
				continue
			}
			author, submittedAt := str(rv, "user.login"), str(rv, "submitted_at")
			id := at(rv, "id")
			h := reviewHash(id, author, state, body, submittedAt)
			hashes = append(hashes, h)
			if submittedAt > maxAt {
				maxAt = submittedAt
			}
			projected = append(projected, projReview{
				item: map[string]any{
					"id": id, "pr": at(pr, "number"), "author": author,
					"state": state, "body": body, "submitted_at": submittedAt,
				},
				hash:        h,
				state:       state,
				submittedAt: submittedAt,
			})
		}
		digest := reviewDigest(hashes)
		summaries[n] = prSummary{digest: digest, maxAt: maxAt}

		sortedHashes := slices.Clone(hashes)
		slices.Sort(sortedHashes)
		sortedHashes = slices.Compact(sortedHashes)
		if len(sortedHashes) > 0 {
			nextWindow[n] = PRReviewCursor{Seen: sortedHashes}
		} else {
			nextWindow[n] = PRReviewCursor{}
		}

		// Suppress reviews already accounted for by the previous cursor.
		if inWindow && prevPR.Digest != "" && digest == prevPR.Digest {
			continue
		}
		var seenSet map[string]bool
		if inWindow && prevPR.Digest == "" && len(prevPR.Seen) > 0 {
			seenSet = make(map[string]bool, len(prevPR.Seen))
			for _, h := range prevPR.Seen {
				seenSet[h] = true
			}
		}
		cutoff := ""
		if !inWindow {
			cutoff = cursor.PRUpdatedAt[n]
			if cutoff == "" && cursor.WindowFloor != "" {
				cutoff = cursor.WindowFloor
			}
		}
		for _, rv := range projected {
			switch {
			// A review the last poll read as it is now is no news.
			case inWindow && prevPR.Digest == "" && seenSet[rv.hash]:
				continue
			case inWindow && prevPR.Digest != "" && rv.submittedAt <= prevPR.MaxAt && rv.state != "DISMISSED":
				continue
			// Nor is one a pull request new to the window had at the last poll,
			// unless it is dismissed: GitHub does not date a dismissal, which
			// may have come after the last poll read the review.
			case !inWindow && cutoff != "" && rv.submittedAt <= cutoff && rv.state != "DISMISSED":
				continue
			}
			reviews = append(reviews, rv.item)
		}
	}

	nextCursor := RepoCursor{
		Polled:            true,
		CommentMark:       nextCommentMark,
		ReviewCommentMark: nextReviewCommentMark,
	}
	if len(nextWindow) > 0 {
		nextCursor.WindowReviews = nextWindow
	}
	if rest := active[len(window):]; len(rest) > 0 {
		keep := min(len(rest), maxOutOfWindowPRs)
		nextCursor.PRUpdatedAt = make(map[int64]string, keep)
		for _, pr := range rest[:keep] {
			nextCursor.PRUpdatedAt[num(pr, "number")] = str(pr, "updated_at")
		}
		if len(rest) > keep {
			nextCursor.WindowFloor = str(rest[keep], "updated_at")
		}
	}
	compactRepoCursor(&nextCursor, func(n int64) (string, string) {
		s := summaries[n]
		return s.digest, s.maxAt
	}, active[len(window):])

	// A full page may have pushed newer runs of a workflow off it, so a run
	// older than every run on a full page may not be its workflow's newest.
	// GitHub numbers runs in the order they start.
	var horizon int64
	for _, page := range [][]any{onDefault.Runs, releases.Runs} {
		if len(page) < perPage {
			continue
		}
		oldest := num(page[0], "id")
		for _, run := range page {
			oldest = min(oldest, num(run, "id"))
		}
		horizon = max(horizon, oldest)
	}
	runs := slices.DeleteFunc(slices.Concat(onDefault.Runs, releases.Runs), func(run any) bool {
		event := str(run, "event")
		return strings.HasPrefix(event, "pull_request") || event == "dynamic"
	})
	workflows := map[string]any{}
	for _, run := range latestRuns(runs) {
		state := "unknown"
		if settled(run) && num(run, "id") >= horizon {
			state = runState(str(run, "status"), str(run, "conclusion"))
		}
		addWorkflow(workflows, "workflow:"+str(run, "name"), state)
	}
	for _, w := range workflowList {
		if name := "workflow:" + str(w, "name"); str(w, "state") == "active" && workflows[name] == nil {
			workflows[name] = "unknown"
		}
	}

	obs, fresh, err := p.result(transition.Observation{
		"issues":    issues,
		"prs":       prs,
		"comments":  comments,
		"reviews":   reviews,
		"workflows": workflows,
	})
	if err != nil {
		return nil, RepoCursor{}, false, err
	}
	return obs, nextCursor, fresh, nil
}

func reviewHash(id any, author, state, body, submittedAt string) string {
	raw, _ := transition.Canonical(map[string]any{
		"id": id, "author": author, "state": state, "body": body, "submitted_at": submittedAt,
	})
	sum := sha256.Sum256(raw)
	return base64.RawURLEncoding.EncodeToString(sum[:8])
}

func reviewDigest(hashes []string) string {
	if len(hashes) == 0 {
		return ""
	}
	sorted := slices.Clone(hashes)
	slices.Sort(sorted)
	h := sha256.New()
	for _, s := range sorted {
		h.Write([]byte(s))
		h.Write([]byte{0})
	}
	return base64.RawURLEncoding.EncodeToString(h.Sum(nil)[:8])
}

// compactRepoCursor keeps the JSON-encoded cursor under maxRepoCursorBytes.
// It preserves exact per-review hashes for small/typical repos and degrades
// the busiest PRs first to Digest+MaxAt, then trims oldest PRUpdatedAt entries
// into WindowFloor if still needed.
func compactRepoCursor(c *RepoCursor, summary func(int64) (digest, maxAt string), outOfWindow []any) {
	encodedLen := func() int {
		b, _ := json.Marshal(c)
		return len(b)
	}
	if encodedLen() <= maxRepoCursorBytes {
		return
	}
	// Sort window PRs by descending Seen count (tie-break PR number) so we
	// compact the largest review lists first, deterministically.
	type prCount struct {
		n     int64
		count int
	}
	var candidates []prCount
	for n, rc := range c.WindowReviews {
		if len(rc.Seen) > 2 {
			candidates = append(candidates, prCount{n: n, count: len(rc.Seen)})
		}
	}
	slices.SortFunc(candidates, func(a, b prCount) int {
		return cmp.Or(cmp.Compare(b.count, a.count), cmp.Compare(a.n, b.n))
	})
	for _, cand := range candidates {
		digest, maxAt := summary(cand.n)
		c.WindowReviews[cand.n] = PRReviewCursor{Digest: digest, MaxAt: maxAt}
		if encodedLen() <= maxRepoCursorBytes {
			return
		}
	}
	// If still over budget, trim oldest out-of-window PRUpdatedAt entries into
	// WindowFloor. outOfWindow is sorted newest-first, so walk backwards.
	for i := min(len(outOfWindow), maxOutOfWindowPRs) - 1; i >= 0 && encodedLen() > maxRepoCursorBytes; i-- {
		n := num(outOfWindow[i], "number")
		if ts, ok := c.PRUpdatedAt[n]; ok {
			if ts > c.WindowFloor {
				c.WindowFloor = ts
			}
			delete(c.PRUpdatedAt, n)
		}
	}
	if len(c.PRUpdatedAt) == 0 {
		c.PRUpdatedAt = nil
	}
}

// addWorkflow sets workflows[name] to state. Two workflows may share a name.
// One that reads unknown makes the name unknown, since the state the caller
// keeps for it may be the other's, unless the other failed, which no kept
// state is worse than. Otherwise the worse state wins.
func addWorkflow(workflows map[string]any, name, state string) {
	prev, ok := workflows[name].(string)
	switch {
	case !ok:
		workflows[name] = state
	case state == "unknown":
		if rank(prev) < rank("failure") {
			workflows[name] = state
		}
	case prev == "unknown":
		if rank(state) == rank("failure") {
			workflows[name] = state
		}
	default:
		addState(workflows, name, state)
	}
}

// settled reports a run whose result says how the code is: not in flight
// or waiting for a deployment's approval, and not cancelled or skipped, as a
// run a newer push superseded or a condition held back is. A run that ended
// asking for action, action_required, has settled.
func settled(run any) bool {
	switch runState(str(run, "status"), str(run, "conclusion")) {
	case "pending", "waiting", "cancelled", "skipped":
		return false
	}
	return true
}

// repoComments projects repository-wide comments. link names the URL of the
// issue or pull request a comment is on.
func repoComments(items []any, kind, link string) []any {
	out := projectComments(items, kind)
	for i, c := range out {
		n, _ := strconv.ParseInt(path.Base(str(items[i], link)), 10, 64)
		c.(map[string]any)["number"] = json.Number(strconv.FormatInt(n, 10))
		c.(map[string]any)["created_at"] = str(items[i], "created_at")
	}
	return out
}

func labelNames(v any) []any {
	var names []string
	labels, _ := at(v, "labels").([]any)
	for _, l := range labels {
		names = append(names, str(l, "name"))
	}
	return sortedAny(names)
}

// Run observes a workflow run: status (pending | waiting | action_required |
// completed), conclusion and head_sha.
func (g *GitHub) Run(ctx context.Context, cache *Cache, r Ref) (transition.Observation, bool, error) {
	p := g.start(ctx, cache)
	defer p.cancel()
	var run struct {
		Status     string `json:"status"`
		Conclusion string `json:"conclusion"`
		HeadSHA    string `json:"head_sha"`
	}
	p.object(g.repoURL(r, "/actions/runs/%d", r.Number), &run)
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
		if file := str(c, "path"); file != "" {
			item["path"] = file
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
	Now func() time.Time

	mu      sync.Mutex
	token   string
	retryAt time.Time
}

const tokenRetry = time.Minute

func (t *Token) now() time.Time {
	if t.Now != nil {
		return t.Now()
	}
	return time.Now()
}

// Get returns the token, or "" to poll unauthenticated.
func (t *Token) Get(ctx context.Context) string {
	t.mu.Lock()
	defer t.mu.Unlock()
	now := t.now()
	if t.token == "" && !now.Before(t.retryAt) {
		if t.token = resolveToken(ctx); t.token == "" && ctx.Err() == nil {
			t.retryAt = now.Add(tokenRetry)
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
