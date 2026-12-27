package source

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/chhoumann/rouse/internal/redact"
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
	Log     *slog.Logger // nil means slog.Default
	// PointsPerMinute is the REST budget all polls share, 0 for GitHub's
	// documented 900. A GitHub Enterprise Server sets its own.
	PointsPerMinute int
	// OnRateLimit, if set, is called once when the shared quota transitions
	// into a paused state (or extends an active pause) and once when polling
	// resumes after a pause lifts.
	OnRateLimit func(RateLimitStatus)

	quota quota
}

// RateLimitStatus returns the current shared GitHub REST rate-limit state.
func (g *GitHub) RateLimitStatus() RateLimitStatus {
	now := time.Now
	if g.Fetcher != nil && g.Fetcher.Now != nil {
		now = g.Fetcher.Now
	}
	return g.quota.status(now())
}

func (g *GitHub) notifyRateLimit(st RateLimitStatus, changed bool) {
	if changed && g.OnRateLimit != nil {
		g.OnRateLimit(st)
	}
}

// SharesQuota reports whether an HTTP request to rawURL with header shares this
// GitHub client's core REST API origin and authentication bucket (same
// bearer/token credential, or both unauthenticated). Non-core resources such as
// /search and /graphql and non-bearer/token auth schemes (such as Basic) are
// excluded so separate buckets never pause core watches.
func (g *GitHub) SharesQuota(ctx context.Context, rawURL string, header http.Header) bool {
	base, err := url.Parse(g.BaseURL)
	if err != nil {
		return false
	}
	u, err := url.Parse(rawURL)
	if err != nil || !sameOrigin(u, base) || !isCoreRESTPath(u.Path, base.Path) {
		return false
	}
	reqTok, ok := parseAuth(header)
	if !ok {
		return false
	}
	ghTok := ""
	if g.Token != nil {
		ghTok = g.Token.Get(ctx)
	}
	return reqTok == ghTok
}

// isCoreRESTPath reports whether reqPath is a core GitHub REST path under
// basePath, excluding separate rate-limit buckets such as /search and /graphql.
func isCoreRESTPath(reqPath, basePath string) bool {
	rel := path.Clean("/" + reqPath)
	base := strings.TrimRight(path.Clean("/"+basePath), "/")
	if base != "" {
		if rel != base && !strings.HasPrefix(rel, base+"/") {
			return false
		}
		rel = strings.TrimPrefix(rel, base)
		if rel == "" {
			rel = "/"
		}
	}
	first, _, _ := strings.Cut(strings.TrimPrefix(rel, "/"), "/")
	return !strings.EqualFold(first, "search") && !strings.EqualFold(first, "graphql")
}

// parseAuth extracts a Bearer or token credential from header. It returns
// ("", true) only when no Authorization header is set, (<token>, true) for a
// single Bearer/token header, and ("", false) for Basic, other schemes, or
// duplicate Authorization headers.
func parseAuth(header http.Header) (string, bool) {
	var nonEmpty []string
	for _, v := range header.Values("Authorization") {
		if s := strings.TrimSpace(v); s != "" {
			nonEmpty = append(nonEmpty, s)
		}
	}
	if len(nonEmpty) == 0 {
		return "", true
	}
	if len(nonEmpty) > 1 {
		return "", false
	}
	fields := strings.Fields(nonEmpty[0])
	if len(fields) == 2 && (strings.EqualFold(fields[0], "bearer") || strings.EqualFold(fields[0], "token")) {
		return fields[1], true
	}
	return "", false
}

// PollJSON fetches a JSON document from a GitHub REST endpoint using the shared
// GitHub quota, pause state, and conditional-request cache while preserving the
// caller's request headers.
func (g *GitHub) PollJSON(ctx context.Context, cache *Cache, rawURL string, header http.Header, fields map[string]string) (transition.Observation, bool, error) {
	p := g.startWithHeader(ctx, cache, header)
	defer p.cancel()
	if p.failed() {
		return p.result(nil)
	}
	resp, err := p.get(rawURL)
	if err != nil {
		p.note(false, err)
		return p.result(nil)
	}
	if !resp.fresh {
		_, _, err := p.result(nil)
		return nil, false, err
	}
	var doc any
	if err := transition.Decode(resp.body, &doc); err != nil {
		cache.drop(rawURL)
		p.note(false, fmt.Errorf("GET %s: %w", redact.URL(rawURL), err))
		return p.result(nil)
	}
	p.note(true, nil)
	return p.result(Extract(doc, fields))
}

// perPage is GitHub's maximum page size.
const perPage = 100

func (g *GitHub) header(ctx context.Context) (http.Header, string) {
	h := http.Header{}
	h.Set("Accept", "application/vnd.github+json")
	h.Set("X-GitHub-Api-Version", "2022-11-28")
	h.Set("User-Agent", "rouse")
	tok := g.Token.Get(ctx)
	if tok != "" {
		h.Set("Authorization", "Bearer "+tok)
	}
	return h, tok
}

func (g *GitHub) repoURL(r Ref, format string, args ...any) string {
	return fmt.Sprintf("%s/repos/%s/%s", strings.TrimSuffix(g.BaseURL, "/"), r.Owner, r.Repo) + fmt.Sprintf(format, args...)
}

// poll runs one conditional fetch session. It is safe for concurrent use by
// goroutines within a single poll; after the first error sibling requests are
// cancelled and subsequent fetches are no-ops. After a rate limit, though, the
// requests GitHub already has may finish, since they are paid for and the next
// poll goes on from them.
type poll struct {
	g      *GitHub
	ctx    context.Context
	cancel context.CancelFunc
	queue  context.Context // ends the wait of requests not sent yet
	leave  context.CancelFunc
	cache  *Cache
	header http.Header
	token  string

	mu    sync.Mutex
	fresh bool
	err   error
}

func (g *GitHub) start(ctx context.Context, cache *Cache) *poll {
	p := g.startBase(ctx, cache)
	if !p.failed() {
		p.header, p.token = g.header(p.ctx)
	}
	return p
}

func (g *GitHub) startWithHeader(ctx context.Context, cache *Cache, header http.Header) *poll {
	p := g.startBase(ctx, cache)
	if !p.failed() {
		p.header = header
		p.token, _ = parseAuth(header)
	}
	return p
}

func (g *GitHub) startBase(ctx context.Context, cache *Cache) *poll {
	pctx, cancel := context.WithCancel(ctx)
	queue, leave := context.WithCancel(pctx)
	p := &poll{g: g, ctx: pctx, cancel: cancel, queue: queue, leave: leave, cache: cache}
	if until, paused := g.quota.paused(g.Fetcher.Now()); paused {
		p.err = &RateLimitError{Until: until}
		cancel()
		return p
	}
	return p
}

func (p *poll) failed() bool {
	p.mu.Lock()
	failed := p.err != nil
	p.mu.Unlock()
	return failed
}

// get is every request a poll makes. It spends the quota all polls share.
func (p *poll) get(url string) (response, error) {
	q, points, now := &p.g.quota, cmp.Or(p.g.PointsPerMinute, pointsPerMinute), p.g.Fetcher.Now
	release, err := q.acquire(p.queue, points, now)
	if err != nil {
		return response{}, err
	}
	defer release()
	resp, err := p.g.Fetcher.fetch(p.ctx, p.cache, url, p.header, func(redirect http.Header) error {
		p.g.notifyRateLimit(q.observe(redirect, now()))
		return q.spend(p.queue, points, now)
	})
	if err == nil {
		p.g.notifyRateLimit(q.observe(resp.header, now()))
	} else if se, ok := errors.AsType[*StatusError](err); ok {
		p.g.notifyRateLimit(q.observe(se.Header, now()))
	}
	return resp, err
}

// getAt is get for a resource known to be at version, or at no known one if it
// is "". A page an earlier, failed poll read at that version takes no request.
func (p *poll) getAt(url, version string) (response, error) {
	if e, ok := p.cache.load(url); ok && version != "" && e.version == version {
		p.cache.store(url, e)
		// As with a 304, a page may follow that the link does not name.
		return response{body: e.body, fresh: e.unreported, notModified: true, link: e.link}, nil
	}
	return p.get(url)
}

func (p *poll) object(url string, out any) {
	if p.failed() {
		return
	}
	resp, err := p.get(url)
	if err == nil {
		if err = transition.Decode(resp.body, out); err != nil {
			p.cache.drop(url)
		}
	}
	p.note(resp.fresh, err)
}

// pager walks a list endpoint a page at a time, each page conditional on its
// own validators. It follows the rel="next" link GitHub sends (RFC 8288).
type pager struct {
	p    *poll
	url  string // the list, without paging parameters
	key  string // the array in an object page, such as "check_runs", or "" when the page is the array
	next string // the page to read next, or "" after the last one
	page int
	date string          // the first page's Date header
	done map[string]bool // the pages read
	// version is the state the whole list is known to be at, or "". See getAt.
	version string
}

func (p *poll) pager(url, key string) *pager {
	return &pager{p: p, url: url, key: key, next: pageURL(url, perPage, 1), done: map[string]bool{}}
}

func (l *pager) more() bool { return l.next != "" && !l.p.failed() }

// read returns the next page. With optional, a list that does not exist, which
// answers 404 on its first page, is empty and not an error.
func (l *pager) read(optional bool) []any {
	at := l.next
	l.next = ""
	l.page++
	resp, err := l.p.getAt(at, l.version)
	if optional && l.page == 1 && isStatus(err, http.StatusNotFound) {
		l.p.noteMissing(at, l.url, http.StatusNotFound)
		return nil
	}
	if err != nil {
		l.fail(err)
		return nil
	}
	l.done[at] = true
	batch, err := l.decode(resp.body)
	next := ""
	if err == nil {
		next, err = l.after(at, resp, len(batch) >= perPage)
	}
	if err != nil {
		l.fail(err)
		return nil
	}
	// Only now is the page good enough to go on from.
	e, _ := l.p.cache.load(at)
	e.list, e.version = l.url, l.version
	l.p.cache.store(at, e)
	if !resp.notModified {
		l.p.cache.readAnew(l.url)
	}
	l.p.note(resp.fresh, nil)
	if l.page == 1 {
		l.date = resp.header.Get("Date")
	}
	l.next = next
	return batch
}

// fail ends the poll. Unless the list only has to wait, or stopped for another
// request's error, one of the pages read may have led to err with a bad link or
// body, so the next poll reads them all anew.
func (l *pager) fail(err error) {
	if !errors.As(err, new(*RateLimitError)) && !errors.Is(err, context.Canceled) && len(l.done) > 0 {
		for at := range l.done {
			l.p.cache.drop(at)
		}
		l.p.cache.readAnew(l.url)
	}
	l.p.note(false, err)
}

func (l *pager) decode(body []byte) ([]any, error) {
	var doc any
	if err := transition.Decode(body, &doc); err != nil {
		return nil, fmt.Errorf("GET %s: %w", redact.URL(l.url), err)
	}
	list, _ := transition.Lookup(doc, l.key)
	batch, ok := list.([]any)
	if !ok {
		return nil, fmt.Errorf("GET %s: page %d has no list %q", redact.URL(l.url), l.page, l.key)
	}
	return batch, nil
}

// after is the page that follows the one read from at. A 304 vouches for the
// items of a full last page, not that no page has followed it since, so that one
// is worth a look, as is a full page from a server that sends no links. A link to
// another origin, as behind a proxy, says there is a page but never gets the
// token.
func (l *pager) after(at string, resp response, full bool) (string, error) {
	base, err := url.Parse(at)
	if err != nil {
		return "", fmt.Errorf("GET %s: bad request", redact.URL(l.url))
	}
	link, err := nextLink(resp.link, base)
	if err != nil {
		return "", fmt.Errorf("GET %s: page %d: %w", redact.URL(l.url), l.page, err)
	}
	next := ""
	switch {
	case link != nil && sameOrigin(link, base):
		next = link.String()
	case link != nil || full && (resp.link == "" || resp.notModified):
		next = pageURL(l.url, perPage, l.page+1)
	}
	if l.done[next] {
		return "", fmt.Errorf("GET %s: page %d links back to a page before it", redact.URL(l.url), l.page)
	}
	return next, nil
}

func pageURL(url string, perPage, page int) string {
	sep := "?"
	if strings.Contains(url, "?") {
		sep = "&"
	}
	return fmt.Sprintf("%s%sper_page=%d&page=%d", url, sep, perPage, page)
}

func (l *pager) rest(optional bool) []any {
	items := []any{}
	for l.more() {
		items = append(items, l.read(optional)...)
	}
	if l.p.failed() {
		return nil
	}
	return items
}

func isStatus(err error, code int) bool {
	var se *StatusError
	return errors.As(err, &se) && se.Code == code
}

// noteMissing records that url answered status, 404 or 403, and that the poll
// goes on without it. It reports whether that is new since the last poll.
func (p *poll) noteMissing(url, list string, status int) bool {
	prev, _ := p.cache.load(url)
	changed := prev.missing != status
	fresh := changed || prev.unreported
	p.cache.store(url, entry{missing: status, unreported: fresh, list: list})
	p.note(fresh, nil)
	return changed
}

// list fetches every page of url. key names the array in an object page.
func (p *poll) list(url, key string) []any { return p.pager(url, key).rest(false) }

// optionalList is list for a resource that may be missing: a 404 on page 1 is
// not an error. A 404 on a later page fails the poll and leaves page 1's cache
// entry intact.
func (p *poll) optionalList(url, key string) []any { return p.pager(url, key).rest(true) }

// forEach runs fn(0)..fn(n-1) concurrently, stopping dispatch early if the poll
// fails or ctx is cancelled. The shared quota bounds the requests in flight, so
// more goroutines than it has slots would only wait.
func (p *poll) forEach(n int, fn func(i int)) {
	if n <= 0 || p.failed() {
		return
	}
	if err := p.ctx.Err(); err != nil {
		p.note(false, err)
		return
	}
	workers := min(maxConcurrent, n)
	var idx atomic.Int64
	var wg sync.WaitGroup
	wg.Add(workers)
	for range workers {
		go func() {
			defer wg.Done()
			for {
				if p.failed() {
					return
				}
				if err := p.ctx.Err(); err != nil {
					p.note(false, err)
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
	if err := p.ctx.Err(); err != nil && !p.failed() {
		p.note(false, err)
	}
}

func (p *poll) parallel(tasks ...func()) {
	p.forEach(len(tasks), func(i int) { tasks[i]() })
}

// note drops the token after a 401, so the next poll resolves a new one.
// On the first error, it cancels sibling requests, or after a rate limit only
// the ones not sent yet, and prefers propagating a RateLimitError over a
// secondary cancellation error.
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
		var st RateLimitStatus
		var changed bool
		err, st, changed = p.g.quota.limit(rl, p.g.Fetcher.Now())
		p.g.notifyRateLimit(st, changed)
	case errors.As(err, &se) && se.Code == http.StatusUnauthorized:
		p.g.Token.ResetIf(p.token)
	}
	p.mu.Lock()
	p.fresh = p.fresh || fresh
	first := p.err == nil
	if first || (isRL && !errors.As(p.err, new(*RateLimitError))) {
		p.err = err
	}
	p.mu.Unlock()
	switch {
	case first && isRL:
		p.leave()
	case first:
		p.cancel()
	}
}

func (p *poll) result(obs transition.Observation) (transition.Observation, bool, error) {
	ctxErr := p.ctx.Err()
	p.cancel()
	p.mu.Lock()
	err, fresh := p.err, p.fresh
	p.mu.Unlock()
	if err == nil && ctxErr != nil {
		err = ctxErr
	}
	if err != nil {
		return nil, false, err
	}
	p.g.notifyRateLimit(p.g.quota.succeeded(p.g.Fetcher.Now()))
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
	if p.failed() {
		return p.result(nil)
	}
	checkRunsURL := g.repoURL(r, "/commits/%s/check-runs", pull.Head.SHA)
	statusURL := g.repoURL(r, "/commits/%s/status", pull.Head.SHA)
	workflowsURL := g.repoURL(r, "/actions/runs?head_sha=%s", pull.Head.SHA)
	reviewsURL := g.repoURL(r, "/pulls/%d/reviews", r.Number)
	issueCommentsURL := g.repoURL(r, "/issues/%d/comments", r.Number)
	reviewCommentsURL := g.repoURL(r, "/pulls/%d/comments", r.Number)
	cache.expect([]string{checkRunsURL, statusURL, workflowsURL, reviewsURL, issueCommentsURL, reviewCommentsURL})

	var (
		runs, statuses, workflows              []any
		reviews, issueComments, reviewComments []any
	)
	p.parallel(
		func() { runs = p.list(checkRunsURL, "check_runs") },
		func() { statuses = p.list(statusURL, "statuses") },
		func() {
			// Workflow runs from forks that wait for maintainer approval show up only
			// here, as conclusion action_required, before any check run exists. With
			// Actions disabled, this endpoint answers 404.
			workflows = p.optionalList(workflowsURL, "workflow_runs")
		},
		func() { reviews = p.list(reviewsURL, "") },
		func() { issueComments = p.list(issueCommentsURL, "") },
		func() { reviewComments = p.list(reviewCommentsURL, "") },
	)
	if p.failed() {
		return p.result(nil)
	}

	checks := map[string]any{}
	for _, c := range runs {
		addState(checks, str(c, "name"), runState(str(c, "status"), str(c, "conclusion")))
	}
	for _, s := range statuses {
		addState(checks, str(s, "context"), str(s, "state"))
	}
	addWorkflows(checks, workflows)

	comments := projectComments(issueComments, "comment")
	comments = append(comments, projectComments(reviewComments, "review_comment")...)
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
		"head_sha":        pull.Head.SHA,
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
		newest[id] = newerRun(newest[id], run)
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
	var rawComments []any
	p.parallel(
		func() { p.object(g.repoURL(r, "/issues/%d", r.Number), &issue) },
		func() { rawComments = p.list(g.repoURL(r, "/issues/%d/comments", r.Number), "") },
	)
	if p.failed() {
		return p.result(nil)
	}
	comments := projectComments(rawComments, "comment")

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

// RepoCursor holds the compact, durable poll state for a github.repo watch.
// Persisted atomically alongside the watch snapshot, it keeps restart behavior
// exact (no false wakes, no dropped bursts) while leaving source.Cache strictly
// an ephemeral HTTP validator cache.
type RepoCursor struct {
	Polled            bool        `json:"polled,omitempty"`
	CommentMark       string      `json:"comment_mark,omitempty"`
	ReviewCommentMark string      `json:"review_comment_mark,omitempty"`
	Comments          *ListCursor `json:"comments,omitempty"`
	ReviewComments    *ListCursor `json:"review_comments,omitempty"`
	// PRUpdatedAt is the updated_at up to which the reviews of an open pull
	// request are known. WindowReviews holds the identities of those reviews. A
	// pull request in WindowReviews alone is read again. Through v0.5, no
	// pull request was in both: PRUpdatedAt held ones whose reviews were not read.
	PRUpdatedAt   map[int64]string   `json:"pr_updated_at,omitempty"`
	WindowReviews map[int64][]string `json:"window_reviews,omitempty"`
	// PRComments holds the identities of the review comments on each open pull
	// request, on every page, up to the same updated_at.
	PRComments map[int64][]string `json:"pr_comments,omitempty"`
	// WindowFloor is only read. Through v0.5 it was the newest updated_at among
	// the open pull requests that neither map held.
	WindowFloor string `json:"window_floor,omitempty"`
}

// ListCursor is what a poll read of a list sorted newest first: the identity of
// each item, and the oldest one, unless the poll read the list to its end. An
// item older than that was there before, on a page the poll did not read.
type ListCursor struct {
	Seen    []string `json:"seen"`
	FloorAt string   `json:"floor_at,omitempty"`
	FloorID int64    `json:"floor_id,omitempty"`
}

func (c *ListCursor) before(createdAt string, id int64) bool {
	return cmp.Or(strings.Compare(createdAt, c.FloorAt), cmp.Compare(id, c.FloorID)) < 0
}

// commentsSince reads the repository's comments at url, newest first, and
// returns the ones that are new or edited since the last poll. It reads until a
// page reaches past mark, the newest timestamp the last poll read, so a burst
// longer than a page hides nothing, even one within the second GitHub dates
// that comment to, and a quiet list costs one request. A first poll reads until
// a page holds a comment the watch keeps, so ignored ones never hide the latest
// exchange.
//
// Through v0.5 a cursor held the mark alone. That does not tell a comment read
// in the second of the mark from one that came later in it, so the first poll
// after such a cursor takes all up to the mark as read. One that did come later
// in that second is not reported. The comments taken as read are in reread, to
// refresh the ones the caller still has.
func (p *poll) commentsSince(url, kind, link string, polled bool, mark string, last *ListCursor, keeps func([]any) bool) (news, reread []any, nextMark string, next *ListCursor) {
	legacy := polled && last == nil
	if last == nil {
		last = &ListCursor{}
	}
	seen := set(last.Seen)
	next = &ListCursor{Seen: []string{}}
	news = []any{}
	list := p.pager(url, "")
	for list.more() {
		batch := repoComments(list.read(false), kind, link)
		for _, c := range batch {
			createdAt, id := str(c, "created_at"), num(c, "id")
			nextMark = max(nextMark, createdAt)
			next.FloorAt, next.FloorID = createdAt, id
			h := identity(c)
			next.Seen = append(next.Seen, h)
			switch {
			case legacy && createdAt <= mark:
				reread = append(reread, c)
			case !seen[h] && !last.before(createdAt, id):
				news = append(news, c)
			}
		}
		if polled && len(batch) > 0 && next.FloorAt < mark || !polled && keeps(batch) {
			break
		}
	}
	if list.next == "" {
		next.FloorAt, next.FloorID = "", 0
	}
	slices.Sort(next.Seen)
	next.Seen = slices.Compact(next.Seen)
	return news, reread, nextMark, next
}

// Repo observes a repository:
//
//	issues     #number -> {title, author, labels} of each open issue
//	prs        #number -> {title, author, draft, head_sha, labels} of each open pull request
//	comments   issue and pull request comments and review comments, newest first, new or edited since the last poll
//	reread     on the first poll after a cursor of v0.5, older comments, in case the caller has an outdated copy; else absent
//	reviews    reviews submitted or changed since the last poll on open pull requests
//	workflows  workflow:<name> -> state of its newest run on the default branch or for a release, or "unknown"
//
// A workflow reads "unknown" when its newest run has not settled, or when it
// has none there. GitHub lists a re-run in place of the run it repeats, so the
// run before is no news about the result the re-run replaces. The caller keeps
// the workflow's last state instead.
//
// keeps reports whether the watch keeps any of the given comments; nil means it
// keeps them all.
//
// No issue or pull request entry changes when someone comments, so a comment
// an ignore filter drops moves nothing. Every request is conditional, so a
// quiet repository costs no primary rate limit.
func (g *GitHub) Repo(ctx context.Context, cache *Cache, cursor RepoCursor, r Ref, keeps func(comments []any) bool) (transition.Observation, RepoCursor, bool, error) {
	p := g.start(ctx, cache)
	defer p.cancel()
	if keeps == nil {
		keeps = func(comments []any) bool { return len(comments) > 0 }
	}

	var (
		openIssues, pulls             []any
		pullsAsOf                     string
		issueComments, reviewComments []any
		rereadIssue, rereadReview     []any
		workflows                     map[string]any
	)
	nextCursor := RepoCursor{Polled: true}

	// Phase 1: fetch independent repository endpoints concurrently.
	p.parallel(
		func() {
			var repo struct {
				DefaultBranch string `json:"default_branch"`
			}
			p.object(g.repoURL(r, ""), &repo)
			if p.failed() {
				return
			}
			workflows = p.repoWorkflows(r, repo.DefaultBranch)
		},
		func() {
			openIssues = p.list(g.repoURL(r, "/issues?state=open"), "")
		},
		func() {
			list := p.pager(g.repoURL(r, "/pulls?state=open"), "")
			pulls = list.rest(false)
			if at, err := http.ParseTime(list.date); err == nil {
				pullsAsOf = at.UTC().Format(time.RFC3339)
			}
		},
		func() {
			issueComments, rereadIssue, nextCursor.CommentMark, nextCursor.Comments = p.commentsSince(g.repoURL(r, "/issues/comments?sort=created&direction=desc"),
				"comment", "issue_url", cursor.Polled, cursor.CommentMark, cursor.Comments, keeps)
		},
		func() {
			reviewComments, rereadReview, nextCursor.ReviewCommentMark, nextCursor.ReviewComments = p.commentsSince(g.repoURL(r, "/pulls/comments?sort=created&direction=desc"),
				"review_comment", "pull_request_url", cursor.Polled, cursor.ReviewCommentMark, cursor.ReviewComments, keeps)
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
	reviews, prComments := p.pullsSince(r, pulls, pullsAsOf, cursor, &nextCursor)
	if p.failed() {
		obs, fresh, err := p.result(nil)
		return obs, RepoCursor{}, fresh, err
	}

	// The two reads of a review comment overlap. The pull request's is later.
	later := map[int64]bool{}
	for _, c := range prComments {
		later[num(c, "id")] = true
	}
	reviewComments = slices.DeleteFunc(reviewComments, func(c any) bool { return later[num(c, "id")] })
	out := transition.Observation{
		"issues":    issues,
		"prs":       prs,
		"comments":  slices.Concat(issueComments, reviewComments, prComments),
		"reviews":   reviews,
		"workflows": workflows,
	}
	if reread := append(rereadIssue, rereadReview...); len(reread) > 0 {
		out["reread"] = reread
	}
	obs, fresh, err := p.result(out)
	if err != nil {
		return nil, RepoCursor{}, false, err
	}
	// The cursor can move without a fresh response, once a pull request's
	// updated_at lies in the past.
	return obs, nextCursor, fresh || !reflect.DeepEqual(cursor, nextCursor), nil
}

// pullsSince returns the reviews and review comments on the open pull requests
// that are new or changed since cursor, and records in next what it knows of
// each. GitHub lists reviews only per pull request, so it reads those of the
// pull requests whose updated_at moved, which submitting a review does.
//
// It reads their review comments too. The repository's list has them by the time
// they were drafted, so one drafted a while before its review was submitted
// appears behind newer ones, on a page commentsSince does not reach. The same
// goes for an edit of an old one. The first read of a pull request only learns
// which comments it has: commentsSince reports the ones made since the last
// poll. A closed pull request has only the repository's list.
//
// asOf is GitHub's time when it listed pulls. GitHub dates updates to the
// second, so another review can still land in the second of asOf without moving
// updated_at. Such a pull request is read again next time.
func (p *poll) pullsSince(r Ref, pulls []any, asOf string, cursor RepoCursor, next *RepoCursor) (news, comments []any) {
	active := slices.Clone(pulls)
	slices.SortFunc(active, func(a, b any) int {
		return cmp.Or(strings.Compare(str(b, "updated_at"), str(a, "updated_at")), cmp.Compare(num(b, "number"), num(a, "number")))
	})
	if len(active) > 0 {
		next.PRUpdatedAt = make(map[int64]string, len(active))
		next.WindowReviews = make(map[int64][]string, len(active))
		next.PRComments = make(map[int64][]string, len(active))
	}
	var dirty []any
	for _, pr := range active {
		n, updatedAt := num(pr, "number"), str(pr, "updated_at")
		if updatedAt != "" && updatedAt < asOf {
			next.PRUpdatedAt[n] = updatedAt
		}
		reviews, reviewsRead := cursor.WindowReviews[n]
		comments, commentsRead := cursor.PRComments[n]
		if reviewsRead && commentsRead && updatedAt != "" && cursor.PRUpdatedAt[n] == updatedAt {
			next.WindowReviews[n], next.PRComments[n] = reviews, comments
			continue
		}
		dirty = append(dirty, pr)
	}
	// Pre-sized slots keep the order deterministic, whichever finishes first.
	paths := []string{"/pulls/%d/reviews", "/pulls/%d/comments"}
	lists := make([][]any, len(paths)*len(dirty))
	urls := make([]string, len(lists))
	for i := range urls {
		urls[i] = p.g.repoURL(r, paths[i%len(paths)], num(dirty[i/len(paths)], "number"))
	}
	p.cache.expect(urls)
	p.forEach(len(lists), func(i int) {
		list := p.pager(urls[i], "")
		list.version = next.PRUpdatedAt[num(dirty[i/len(paths)], "number")]
		lists[i] = list.rest(false)
	})
	if p.failed() {
		return nil, nil
	}
	if len(next.PRUpdatedAt) == 0 {
		next.PRUpdatedAt = nil // as it reads back from JSON
	}

	news = []any{}
	for i, pr := range dirty {
		n := num(pr, "number")
		known, read := cursor.WindowReviews[n]
		seen := set(known)
		cutoff := ""
		if !read {
			cutoff = cmp.Or(cursor.PRUpdatedAt[n], cursor.WindowFloor)
		}
		untouched := str(pr, "updated_at") <= cutoff

		hashes := []string{}
		for _, rv := range lists[len(paths)*i] {
			state, body := str(rv, "state"), str(rv, "body")
			// An empty COMMENTED review only holds review comments, which comments has.
			if state == "PENDING" || (state == "COMMENTED" && body == "") {
				continue
			}
			review := map[string]any{
				"id": at(rv, "id"), "author": str(rv, "user.login"), "state": state, "body": body, "submitted_at": str(rv, "submitted_at"),
			}
			h := identity(review)
			hashes = append(hashes, h)
			switch {
			// A review the last poll read as it is now is no news.
			case seen[h] || seen[legacyIdentity(h)]:
				continue
			// Nor is one from before the cursor, on a pull request whose reviews
			// it never read. GitHub does not date a dismissal, so one on a pull
			// request that changed since may be new.
			case cutoff != "" && (untouched || str(review, "submitted_at") <= cutoff && state != "DISMISSED"):
				continue
			}
			review["pr"] = at(pr, "number")
			news = append(news, review)
		}
		slices.Sort(hashes)
		next.WindowReviews[n] = slices.Compact(hashes)

		known, read = cursor.PRComments[n]
		seen, hashes = set(known), []string{}
		for _, c := range repoComments(lists[len(paths)*i+1], "review_comment", "pull_request_url") {
			h := identity(c)
			hashes = append(hashes, h)
			if read && !seen[h] {
				comments = append(comments, c)
			}
		}
		slices.Sort(hashes)
		next.PRComments[n] = slices.Compact(hashes)
	}
	return news, comments
}

func set(items []string) map[string]bool {
	out := make(map[string]bool, len(items))
	for _, item := range items {
		out[item] = true
	}
	return out
}

// identity is the hex SHA-256 of an item, so an edited item has a new one.
func identity(item any) string {
	raw, _ := transition.Canonical(item)
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

// legacyIdentity is how cursors through v0.5 spell the review identity h:
// its first 8 bytes in unpadded URL-safe base64.
func legacyIdentity(h string) string {
	sum, _ := hex.DecodeString(h)
	return base64.RawURLEncoding.EncodeToString(sum[:8])
}

// repoWorkflows reads the state of each workflow's newest run on the default
// branch or for a release.
//
// Server-side filters keep the pages to those runs, so a busy pull request
// queue cannot crowd them. A pull request from a fork's branch of the same name
// is not the default branch, and GitHub's own jobs, such as Dependabot updates
// and Pages builds, run as dynamic events named per job. With Actions disabled,
// the lists answer 404.
//
// The newest page of each list settles the workflows that ran lately. Any other
// active workflow whose file is on the default branch is asked for its own runs.
// Paging on would read the whole history for a workflow that never ran there,
// and read it anew after each run, which moves every page. GitHub keeps a
// workflow active after its file is deleted, so only the file tells that its
// last result is history. Without it, a workflow goes with its runs on the
// newest pages. If the token may not read the files, the other workflows are
// "unknown".
func (p *poll) repoWorkflows(r Ref, branch string) map[string]any {
	newest := map[int64]any{}
	// A list that goes on past its newest page holds older runs than oldest there.
	type cutList struct {
		filter string
		oldest int64
	}
	var cut []cutList
	for i, filter := range []string{"branch=" + url.QueryEscape(branch), "event=release"} {
		list := p.runs(r, "", filter)
		page := list.read(i == 0)
		if page == nil {
			return map[string]any{} // no Actions, or a failed poll
		}
		if list.more() {
			cut = append(cut, cutList{filter, oldestRun(page)})
		}
		for _, run := range branchRuns(page) {
			id := num(run, "workflow_id")
			newest[id] = newerRun(newest[id], run)
		}
	}
	// A run from the list that reaches back least can settle the other one too.
	slices.SortFunc(cut, func(a, b cutList) int { return cmp.Compare(b.oldest, a.oldest) })

	var asked []any
	readable := true
	if len(cut) > 0 {
		var all []any
		var files map[string]bool
		p.parallel(
			func() { all = p.list(p.g.repoURL(r, "/actions/workflows"), "workflows") },
			func() { files, readable = p.workflowFiles(r) },
		)
		for _, w := range all {
			if str(w, "state") == "active" && (files[str(w, "path")] || !readable) {
				asked = append(asked, w)
			}
		}
	}
	found := make([]any, len(asked))
	p.forEach(len(asked), func(i int) {
		id := num(asked[i], "id")
		found[i] = newest[id]
		for _, c := range cut {
			if found[i] != nil && num(found[i], "id") >= c.oldest {
				return
			}
			if !readable {
				found[i] = nil // Its file may be gone, so its last run may be history.
				return
			}
			list := p.runs(r, fmt.Sprintf("/workflows/%d", id), c.filter)
			for list.more() {
				page := list.read(true)
				if page == nil {
					found[i] = nil // The workflow is gone since it was listed, or the poll failed.
					return
				}
				if runs := branchRuns(page); len(runs) > 0 {
					found[i] = newerRun(found[i], runs[0])
					break
				}
			}
		}
	})
	if p.failed() {
		return nil
	}
	for id, run := range newest {
		if len(cut) > 0 && num(run, "id") < cut[0].oldest {
			delete(newest, id) // A newer one may be off the page.
		}
	}
	for i, w := range asked {
		if found[i] != nil {
			newest[num(w, "id")] = found[i]
		}
	}

	workflows := map[string]any{}
	for _, id := range slices.Sorted(maps.Keys(newest)) {
		run, state := newest[id], "unknown"
		if settled(run) {
			state = runState(str(run, "status"), str(run, "conclusion"))
		}
		addWorkflow(workflows, "workflow:"+str(run, "name"), state)
	}
	for _, w := range asked {
		if name := "workflow:" + str(w, "name"); workflows[name] == nil {
			workflows[name] = "unknown"
		}
	}
	return workflows
}

// workflowFiles holds the path of each file in the default branch's workflow
// folder. A repository without the folder answers 404. It reports false if the
// token may not read the folder. A 403 for a rate limit still fails the poll.
func (p *poll) workflowFiles(r Ref) (map[string]bool, bool) {
	at := p.g.repoURL(r, "/contents/.github/workflows")
	resp, err := p.get(at)
	switch {
	case isStatus(err, http.StatusNotFound):
		p.noteMissing(at, "", http.StatusNotFound)
		return nil, true
	case isStatus(err, http.StatusForbidden):
		if p.noteMissing(at, "", http.StatusForbidden) {
			cmp.Or(p.g.Log, slog.Default()).Warn("the GitHub token lacks a permission, so a workflow without a recent run keeps its last state",
				"repo", r.String(), "permission", "Contents: read")
		}
		return nil, false
	}
	var entries []struct {
		Path string `json:"path"`
	}
	if err == nil {
		if err = transition.Decode(resp.body, &entries); err != nil {
			p.cache.drop(at)
		}
	}
	p.note(resp.fresh, err)
	files := make(map[string]bool, len(entries))
	for _, e := range entries {
		files[e.Path] = true
	}
	return files, true
}

// runs lists the runs of the repository, or of the workflow at path, newest first.
func (p *poll) runs(r Ref, path, filter string) *pager {
	return p.pager(p.g.repoURL(r, "/actions%s/runs?exclude_pull_requests=true&%s", path, filter), "workflow_runs")
}

// newerRun is the newer of two runs of a workflow. a may be nil.
func newerRun(a, b any) any {
	if a == nil || newer(b, a) {
		return b
	}
	return a
}

// oldestRun is the lowest ID among runs, or 0 without any.
func oldestRun(runs []any) int64 {
	var oldest int64
	for _, run := range runs {
		if id := num(run, "id"); oldest == 0 || id < oldest {
			oldest = id
		}
	}
	return oldest
}

// branchRuns drops the runs that say nothing about the default branch: those
// for pull requests, and GitHub's own.
func branchRuns(runs []any) []any {
	return slices.DeleteFunc(runs, func(run any) bool {
		event := str(run, "event")
		return strings.HasPrefix(event, "pull_request") || event == "dynamic"
	})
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
		n := commentNumber(items[i], link)
		c.(map[string]any)["number"] = json.Number(strconv.FormatInt(n, 10))
		c.(map[string]any)["created_at"] = str(items[i], "created_at")
	}
	return out
}

func commentNumber(item any, link string) int64 {
	if n := urlTailNumber(str(item, link)); n > 0 {
		return n
	}
	return htmlURLNumber(str(item, "html_url"))
}

func urlTailNumber(raw string) int64 {
	if raw == "" {
		return 0
	}
	u, err := url.Parse(raw)
	if err != nil {
		return 0
	}
	segs := strings.Split(strings.Trim(u.Path, "/"), "/")
	if len(segs) < 2 {
		return 0
	}
	switch segs[len(segs)-2] {
	case "issues", "pulls":
		if n, err := strconv.ParseInt(segs[len(segs)-1], 10, 64); err == nil && n > 0 {
			return n
		}
	}
	return 0
}

func htmlURLNumber(raw string) int64 {
	if raw == "" {
		return 0
	}
	u, err := url.Parse(raw)
	if err != nil {
		return 0
	}
	segs := strings.Split(strings.Trim(u.Path, "/"), "/")
	for i := len(segs) - 2; i >= 0; i-- {
		switch segs[i] {
		case "issues", "pull", "pulls":
			if n, err := strconv.ParseInt(segs[i+1], 10, 64); err == nil && n > 0 {
				return n
			}
		}
	}
	return 0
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
// token`, and caches it until ResetIf. It never caches a miss, so the next poll
// picks up a later login.
type Token struct {
	mu       sync.Mutex
	token    string
	rejected string
}

// Get returns the token, or "" to poll unauthenticated. It resolves without the
// lock, so a gh that hangs holds up only the poll that started it, until that
// poll's request timeout.
func (t *Token) Get(ctx context.Context) string {
	t.mu.Lock()
	token := t.token
	t.mu.Unlock()
	if token != "" {
		return token
	}
	ctx, _, cancel := startRequest(ctx)
	defer cancel()
	token = resolveToken(ctx)
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.token == "" {
		t.token = token
	}
	return t.token
}

// ResetIf clears the cached token only when it still matches failed, so a
// concurrent 401 from an older token never wipes a freshly resolved one.
func (t *Token) ResetIf(failed string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.token == failed {
		t.rejected, t.token = failed, ""
	}
}

// Refresh resolves a token after a 401 reset and reports whether a different
// non-empty token is now available.
func (t *Token) Refresh(ctx context.Context) bool {
	t.mu.Lock()
	rejected := t.rejected
	t.mu.Unlock()
	next := t.Get(ctx)
	return next != "" && next != rejected
}

func resolveToken(ctx context.Context) string {
	for _, name := range []string{"GITHUB_TOKEN", "GH_TOKEN"} {
		if v := os.Getenv(name); v != "" {
			return v
		}
	}
	out, err := exec.CommandContext(ctx, "gh", "auth", "token").Output()
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(out))
}
