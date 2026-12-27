// Package fakegithub is an in-memory GitHub REST API for tests. It serves the
// endpoints rouse polls, with real ETag / 304 behavior and pagination.
package fakegithub

import (
	"cmp"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"hash/fnv"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Check is a check run or a workflow run. A workflow run without a
// WorkflowID gets one derived from its name. A repository's run without a
// HeadBranch ran on the default branch, and one without an Event on a push.
type Check struct {
	Name       string
	Status     string
	Conclusion string
	WorkflowID int64
	RunNumber  int64
	RunAttempt int64
	HeadBranch string
	Event      string
}

type Status struct {
	Context, State string
}

// Comment is a comment or a review. It was created, or submitted, At
// seconds after a fixed time, or ID seconds without an At, so a higher ID is
// newer.
type Comment struct {
	ID       int64
	User     string
	UserType string
	Body     string
	State    string
	At       int64
}

type PR struct {
	Title          string
	User           string
	Draft          bool
	Labels         []string
	State          string
	Merged         bool
	MergeableState string
	HeadSHA        string
	CheckRuns      []Check
	Statuses       []Status
	WorkflowRuns   []Check
	Comments       []Comment
	ReviewComments []Comment
	Reviews        []Comment
	// updated orders pull requests by their last SetPR, as GitHub's
	// updated_at does by their last change, and is never before a comment or
	// review on the pull request.
	updated int64
}

type Issue struct {
	Title     string
	User      string
	State     string
	Labels    []string
	Assignees []string
	Comments  []Comment
}

// Repo is a repository. Its issues and pull requests are the ones SetIssue
// and SetPR hold under its name.
type Repo struct {
	DefaultBranch string
	Runs          []Check
	// WorkflowStates holds the state of a workflow by ID, such as
	// "disabled_manually". A workflow with runs and no state here is active.
	WorkflowStates map[int64]string
	// DeletedWorkflows holds the IDs of workflows whose file is gone from the
	// default branch. GitHub goes on listing them, in the state they had.
	DeletedWorkflows []int64
	// ContentsDenied answers 403 for its files, as to a token without the permission.
	ContentsDenied bool
	// ActionsDisabled answers 404 for its workflow runs.
	ActionsDisabled bool
}

type Run struct {
	Status, Conclusion, HeadSHA string
}

// commit holds the checks attached to one commit. GitHub keeps them per
// commit, so a poll that read the old head still finds its checks after a push.
type commit struct {
	checkRuns, workflowRuns []Check
	statuses                []Status
}

type Server struct {
	*httptest.Server
	mu          sync.Mutex
	repos       map[string]*Repo
	prs         map[string]*PR
	issues      map[string]*Issue
	runs        map[string]*Run
	commits     map[string]commit
	clock       int64
	fail        string
	requests    map[string]int
	pullFetches int
	pull304s    int
	notModified int
	full        int
	quota       *quota
}

// quota is a primary rate limit: so many full responses a window.
type quota struct {
	limit, left int
	window      time.Duration
	reset       time.Time
	now         func() time.Time
	windows     int
}

// Limit gives the server a primary rate limit of n full responses a window. A
// 304 costs nothing, but once the quota is spent even those are refused.
func (s *Server) Limit(n int, window time.Duration, now func() time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.quota = &quota{limit: n, window: window, now: now}
}

// Windows counts the rate limit windows that saw a request.
func (s *Server) Windows() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.quota.windows
}

// charge spends cost from the quota and reports whether there was any left.
func (s *Server) charge(w http.ResponseWriter, cost int) bool {
	q := s.quota
	if q == nil {
		return true
	}
	if now := q.now(); !now.Before(q.reset) {
		q.left, q.reset = q.limit, now.Add(q.window).Truncate(time.Second)
		q.windows++
	}
	spent := q.left == 0
	if !spent {
		q.left -= cost
	}
	w.Header().Set("X-RateLimit-Limit", strconv.Itoa(q.limit))
	w.Header().Set("X-RateLimit-Remaining", strconv.Itoa(q.left))
	w.Header().Set("X-RateLimit-Used", strconv.Itoa(q.limit-q.left))
	w.Header().Set("X-RateLimit-Reset", strconv.FormatInt(q.reset.Unix(), 10))
	if spent {
		w.WriteHeader(http.StatusForbidden)
		w.Write([]byte(`{"message":"API rate limit exceeded"}`))
	}
	return !spent
}

func New() *Server {
	s := &Server{repos: map[string]*Repo{}, prs: map[string]*PR{}, issues: map[string]*Issue{}, runs: map[string]*Run{}, commits: map[string]commit{}, requests: map[string]int{}}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /repos/{o}/{r}", s.repo)
	mux.HandleFunc("GET /repos/{o}/{r}/issues", s.repoIssues)
	mux.HandleFunc("GET /repos/{o}/{r}/pulls", s.repoPulls)
	mux.HandleFunc("GET /repos/{o}/{r}/issues/comments", s.repoComments)
	mux.HandleFunc("GET /repos/{o}/{r}/pulls/comments", s.repoComments)
	mux.HandleFunc("GET /repos/{o}/{r}/pulls/{n}", s.pull)
	mux.HandleFunc("GET /repos/{o}/{r}/pulls/{n}/reviews", s.prList(func(_ *http.Request, p *PR) []any { return comments(p.Reviews) }))
	mux.HandleFunc("GET /repos/{o}/{r}/pulls/{n}/comments", s.prList(func(r *http.Request, p *PR) []any { return s.reviewComments(r, r.PathValue("n"), p) }))
	mux.HandleFunc("GET /repos/{o}/{r}/issues/{n}/comments", s.issueComments)
	mux.HandleFunc("GET /repos/{o}/{r}/issues/{n}", s.issue)
	mux.HandleFunc("GET /repos/{o}/{r}/commits/{sha}/check-runs", s.commitList("check_runs", func(c commit) []any { return checkRuns(c.checkRuns) }))
	mux.HandleFunc("GET /repos/{o}/{r}/commits/{sha}/status", s.commitList("statuses", func(c commit) []any { return statuses(c.statuses) }))
	mux.HandleFunc("GET /repos/{o}/{r}/actions/runs", s.actionsRuns)
	mux.HandleFunc("GET /repos/{o}/{r}/actions/runs/{n}", s.run)
	mux.HandleFunc("GET /repos/{o}/{r}/actions/workflows/{id}/runs", s.actionsRuns)
	mux.HandleFunc("GET /repos/{o}/{r}/actions/workflows", s.workflows)
	mux.HandleFunc("GET /repos/{o}/{r}/contents/.github/workflows", s.workflowFiles)
	s.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.mu.Lock()
		s.requests[r.URL.Path]++
		fail := s.fail != "" && strings.Contains(r.URL.Path, s.fail)
		s.mu.Unlock()
		if fail {
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		mux.ServeHTTP(w, r)
	}))
	return s
}

// Fail answers 502 to every request whose path contains substr, until
// Fail("").
func (s *Server) Fail(substr string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.fail = substr
}

// SetRepo edits the repository name, owner/repo, whose default branch
// starts as main.
func (s *Server) SetRepo(name string, edit func(*Repo)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.repos[name] == nil {
		s.repos[name] = &Repo{DefaultBranch: "main"}
	}
	edit(s.repos[name])
}

func (s *Server) SetPR(ref string, edit func(*PR)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.prs[ref] == nil {
		s.prs[ref] = &PR{State: "open", MergeableState: "clean"}
	}
	p := s.prs[ref]
	edit(p)
	s.clock++
	for _, c := range slices.Concat(p.Comments, p.ReviewComments, p.Reviews) {
		s.clock = max(s.clock, c.ID)
	}
	p.updated = s.clock
	s.commits[p.HeadSHA] = commit{checkRuns: p.CheckRuns, workflowRuns: p.WorkflowRuns, statuses: p.Statuses}
}

func (s *Server) SetIssue(ref string, edit func(*Issue)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.issues[ref] == nil {
		s.issues[ref] = &Issue{State: "open"}
	}
	edit(s.issues[ref])
}

func (s *Server) SetRun(ref string, edit func(*Run)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.runs[ref] == nil {
		s.runs[ref] = &Run{Status: "queued"}
	}
	edit(s.runs[ref])
}

func (s *Server) PullFetches() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.pullFetches
}

// Requests counts the requests whose path contains substr.
func (s *Server) Requests(substr string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for path, count := range s.requests {
		if strings.Contains(path, substr) {
			n += count
		}
	}
	return n
}

// FullResponses counts the responses that carried a body rather than 304.
func (s *Server) FullResponses() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.full
}

func (s *Server) NotModified() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.notModified
}

// PullNotModified counts 304 responses for pull request objects.
func (s *Server) PullNotModified() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.pull304s
}

func ref(r *http.Request) string {
	return fmt.Sprintf("%s/%s#%s", r.PathValue("o"), r.PathValue("r"), r.PathValue("n"))
}

func (s *Server) pull(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.pullFetches++
	p := s.prs[ref(r)]
	if p == nil {
		http.NotFound(w, r)
		return
	}
	if !s.write(w, r, map[string]any{
		"state": p.State, "merged": p.Merged, "mergeable_state": p.MergeableState,
		"head": map[string]any{"sha": p.HeadSHA},
	}) {
		s.pull304s++
	}
}

func (s *Server) prList(list func(*http.Request, *PR) []any) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		s.mu.Lock()
		defer s.mu.Unlock()
		p := s.prs[ref(r)]
		if p == nil {
			http.NotFound(w, r)
			return
		}
		s.writePage(w, r, list(r, p), "")
	}
}

// commitList serves one commit's list, keyed by the path's sha or the
// head_sha query parameter, as pages of an object holding the list at key.
func (s *Server) commitList(key string, list func(commit) []any) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		s.mu.Lock()
		defer s.mu.Unlock()
		sha := r.PathValue("sha")
		if sha == "" {
			sha = r.URL.Query().Get("head_sha")
		}
		s.writePage(w, r, list(s.commits[sha]), key)
	}
}

func (s *Server) issueComments(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if p := s.prs[ref(r)]; p != nil {
		s.writePage(w, r, comments(p.Comments), "")
		return
	}
	if i := s.issues[ref(r)]; i != nil {
		s.writePage(w, r, comments(i.Comments), "")
		return
	}
	http.NotFound(w, r)
}

func (s *Server) issue(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	defer s.mu.Unlock()
	i := s.issues[ref(r)]
	if i == nil {
		http.NotFound(w, r)
		return
	}
	var labels, assignees []any
	for _, l := range i.Labels {
		labels = append(labels, map[string]any{"name": l})
	}
	for _, a := range i.Assignees {
		assignees = append(assignees, map[string]any{"login": a})
	}
	s.write(w, r, map[string]any{"state": i.State, "labels": labels, "assignees": assignees})
}

func (s *Server) run(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	defer s.mu.Unlock()
	run := s.runs[ref(r)]
	if run == nil {
		http.NotFound(w, r)
		return
	}
	s.write(w, r, map[string]any{"status": run.Status, "conclusion": run.Conclusion, "head_sha": run.HeadSHA})
}

func (s *Server) repo(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	defer s.mu.Unlock()
	repo := s.repos[r.PathValue("o")+"/"+r.PathValue("r")]
	if repo == nil {
		http.NotFound(w, r)
		return
	}
	s.write(w, r, map[string]any{"full_name": r.PathValue("o") + "/" + r.PathValue("r"), "default_branch": repo.DefaultBranch})
}

// numbered is one issue or pull request of a repository.
type numbered struct {
	n     int64
	pr    *PR
	issue *Issue
}

// numbers lists the repository's issues and pull requests, newest first.
func (s *Server) numbers(r *http.Request) []numbered {
	prefix := r.PathValue("o") + "/" + r.PathValue("r") + "#"
	var out []numbered
	for ref, p := range s.prs {
		if n, ok := strings.CutPrefix(ref, prefix); ok {
			num, _ := strconv.ParseInt(n, 10, 64)
			out = append(out, numbered{n: num, pr: p})
		}
	}
	for ref, i := range s.issues {
		if n, ok := strings.CutPrefix(ref, prefix); ok {
			num, _ := strconv.ParseInt(n, 10, 64)
			out = append(out, numbered{n: num, issue: i})
		}
	}
	slices.SortFunc(out, func(a, b numbered) int { return cmp.Compare(b.n, a.n) })
	return out
}

func (s *Server) issueURL(r *http.Request, kind string, n int64) string {
	return fmt.Sprintf("%s/repos/%s/%s/%s/%d", s.URL, r.PathValue("o"), r.PathValue("r"), kind, n)
}

// repoIssues lists open issues, and open pull requests as issues, as
// GitHub does.
func (s *Server) repoIssues(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := []any{}
	for _, it := range s.numbers(r) {
		switch {
		case it.issue != nil && it.issue.State == "open":
			out = append(out, map[string]any{"number": it.n, "title": it.issue.Title, "state": "open",
				"user": map[string]any{"login": it.issue.User}, "labels": labels(it.issue.Labels), "comments": len(it.issue.Comments)})
		case it.pr != nil && it.pr.State == "open":
			out = append(out, map[string]any{"number": it.n, "title": it.pr.Title, "state": "open",
				"user": map[string]any{"login": it.pr.User}, "labels": labels(it.pr.Labels), "comments": len(it.pr.Comments),
				"pull_request": map[string]any{"url": s.issueURL(r, "pulls", it.n)}})
		}
	}
	s.writePage(w, r, out, "")
}

func (s *Server) repoPulls(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := []any{}
	for _, it := range s.numbers(r) {
		if p := it.pr; p != nil && p.State == "open" {
			out = append(out, map[string]any{"number": it.n, "title": p.Title, "state": "open", "draft": p.Draft,
				"user": map[string]any{"login": p.User}, "labels": labels(p.Labels), "head": map[string]any{"sha": p.HeadSHA},
				"updated_at": stamp(p.updated)})
		}
	}
	s.writePage(w, r, out, "")
}

// reviewComments lists the review comments on pull request n, the same in the
// pull request's own list as in the repository's.
func (s *Server) reviewComments(r *http.Request, n string, p *PR) []any {
	out := comments(p.ReviewComments)
	for _, c := range out {
		c.(map[string]any)["pull_request_url"] = fmt.Sprintf("%s/repos/%s/%s/pulls/%s", s.URL, r.PathValue("o"), r.PathValue("r"), n)
		c.(map[string]any)["path"] = "main.go"
	}
	return out
}

// repoComments lists the repository's issue and pull request comments, or
// with /pulls/comments its review comments, sorted by creation.
func (s *Server) repoComments(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	defer s.mu.Unlock()
	review := strings.HasSuffix(r.URL.Path, "/pulls/comments")
	var out []any
	for _, it := range s.numbers(r) {
		if review {
			if it.pr != nil {
				out = append(out, s.reviewComments(r, strconv.FormatInt(it.n, 10), it.pr)...)
			}
			continue
		}
		var list []Comment
		switch {
		case !review && it.pr != nil:
			list = it.pr.Comments
		case it.issue != nil:
			list = it.issue.Comments
		}
		for _, c := range comments(list) {
			c.(map[string]any)["issue_url"] = s.issueURL(r, "issues", it.n)
			out = append(out, c)
		}
	}
	slices.SortFunc(out, func(a, b any) int {
		return cmp.Compare(a.(map[string]any)["id"].(int64), b.(map[string]any)["id"].(int64))
	})
	if r.URL.Query().Get("direction") == "desc" {
		slices.Reverse(out)
	}
	s.writePage(w, r, append([]any{}, out...), "")
}

// maxFilteredRuns is how many runs of a filtered list GitHub serves. Its count
// and its links go on past them, to pages without a run.
const maxFilteredRuns = 1000

// actionsRuns serves the workflow runs of one commit, by head_sha, or else of
// the repository or one of its workflows, filtered by branch and event as
// GitHub does.
func (s *Server) actionsRuns(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	repo := s.repos[r.PathValue("o")+"/"+r.PathValue("r")]
	disabled := repo != nil && repo.ActionsDisabled
	s.mu.Unlock()
	if disabled {
		http.NotFound(w, r)
		return
	}
	q := r.URL.Query()
	if q.Has("head_sha") {
		s.commitList("workflow_runs", func(c commit) []any { return workflowRuns(c.workflowRuns) })(w, r)
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	repo = s.repos[r.PathValue("o")+"/"+r.PathValue("r")]
	if repo == nil || repo.ActionsDisabled {
		http.NotFound(w, r)
		return
	}
	// GitHub numbers runs in the order they start, and a re-run keeps its id.
	ids := map[[2]int64]int64{}
	for _, c := range repo.Runs {
		if run := [2]int64{workflowID(c), c.RunNumber}; ids[run] == 0 {
			ids[run] = int64(len(ids) + 1)
		}
	}
	var runs []Check
	listed := map[[2]int64]bool{}
	for _, c := range slices.Backward(repo.Runs) {
		// GitHub lists a run once, at its latest attempt, so a run appended
		// again, as a re-run is, replaces the entry before it.
		run := [2]int64{workflowID(c), c.RunNumber}
		if listed[run] {
			continue
		}
		listed[run] = true
		if id := r.PathValue("id"); id != "" && id != strconv.FormatInt(workflowID(c), 10) {
			continue
		}
		c.HeadBranch, c.Event = cmp.Or(c.HeadBranch, repo.DefaultBranch), cmp.Or(c.Event, "push")
		if b := q.Get("branch"); b != "" && c.HeadBranch != b {
			continue
		}
		if e := q.Get("event"); e != "" && c.Event != e {
			continue
		}
		runs = append(runs, c)
	}
	per, _ := strconv.Atoi(q.Get("per_page"))
	page, _ := strconv.Atoi(q.Get("page"))
	if (page-1)*per >= maxFilteredRuns {
		s.write(w, r, map[string]any{"total_count": 0, "workflow_runs": []any{}})
		return
	}
	out := workflowRuns(runs)
	for i, c := range runs {
		out[i].(map[string]any)["id"] = ids[[2]int64{workflowID(c), c.RunNumber}]
	}
	s.writePage(w, r, out, "workflow_runs")
}

// workflows lists each workflow the repository's runs name, under the name
// of its newest run, as GitHub lists a renamed workflow under its new name.
func (s *Server) workflows(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	defer s.mu.Unlock()
	repo := s.repos[r.PathValue("o")+"/"+r.PathValue("r")]
	if repo == nil || repo.ActionsDisabled {
		http.NotFound(w, r)
		return
	}
	s.writePage(w, r, repo.workflows(), "workflows")
}

// workflowFiles lists the folder of workflow files on the default branch.
func (s *Server) workflowFiles(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	defer s.mu.Unlock()
	files := []any{}
	if repo := s.repos[r.PathValue("o")+"/"+r.PathValue("r")]; repo != nil {
		if repo.ContentsDenied {
			w.Header().Set("X-RateLimit-Remaining", "4999")
			w.WriteHeader(http.StatusForbidden)
			w.Write([]byte(`{"message":"Resource not accessible by personal access token","status":"403"}`))
			return
		}
		for _, workflow := range repo.workflows() {
			w := workflow.(map[string]any)
			path := w["path"].(string)
			if !strings.HasPrefix(path, "dynamic/") && !slices.Contains(repo.DeletedWorkflows, w["id"].(int64)) {
				files = append(files, map[string]any{"path": path, "type": "file"})
			}
		}
	}
	if len(files) == 0 {
		http.NotFound(w, r)
		return
	}
	s.write(w, r, files)
}

func (r *Repo) workflows() []any {
	out := []any{}
	listed := map[int64]bool{}
	for _, c := range slices.Backward(r.Runs) {
		if id := workflowID(c); !listed[id] {
			listed[id] = true
			path := fmt.Sprintf(".github/workflows/%d.yml", id)
			if c.Event == "dynamic" {
				path = fmt.Sprintf("dynamic/%d", id)
			}
			out = append(out, map[string]any{"id": id, "name": c.Name, "path": path, "state": cmp.Or(r.WorkflowStates[id], "active")})
		}
	}
	slices.SortFunc(out, func(a, b any) int {
		return cmp.Compare(a.(map[string]any)["id"].(int64), b.(map[string]any)["id"].(int64))
	})
	return out
}

func labels(names []string) []any {
	out := []any{}
	for _, name := range names {
		out = append(out, map[string]any{"name": name})
	}
	return out
}

// stamp is the time n seconds after a fixed time, as GitHub writes it.
func stamp(n int64) string {
	return time.Unix(1_700_000_000+n, 0).UTC().Format(time.RFC3339)
}

func checkRuns(list []Check) []any {
	out := []any{}
	for _, c := range list {
		out = append(out, map[string]any{"name": c.Name, "status": c.Status, "conclusion": c.Conclusion})
	}
	return out
}

func workflowRuns(list []Check) []any {
	out := []any{}
	for _, c := range list {
		out = append(out, map[string]any{"name": c.Name, "status": c.Status, "conclusion": c.Conclusion,
			"workflow_id": workflowID(c), "run_number": c.RunNumber, "run_attempt": max(c.RunAttempt, 1),
			"head_branch": c.HeadBranch, "event": c.Event})
	}
	return out
}

func workflowID(c Check) int64 {
	if c.WorkflowID != 0 {
		return c.WorkflowID
	}
	h := fnv.New32a()
	h.Write([]byte(c.Name))
	return int64(h.Sum32())
}

func statuses(list []Status) []any {
	out := []any{}
	for _, st := range list {
		out = append(out, map[string]any{"context": st.Context, "state": st.State})
	}
	return out
}

func comments(list []Comment) []any {
	out := []any{}
	for _, c := range list {
		at := stamp(cmp.Or(c.At, c.ID))
		user := map[string]any{"login": c.User}
		if c.UserType != "" {
			user["type"] = c.UserType
		}
		m := map[string]any{"id": c.ID, "body": c.Body, "user": user, "created_at": at}
		if c.State != "" {
			m["state"], m["submitted_at"] = c.State, at
		}
		out = append(out, m)
	}
	return out
}

// writePage serves one page of items per the per_page and page parameters,
// as the array itself or, with a key, inside an object.
func (s *Server) writePage(w http.ResponseWriter, r *http.Request, items []any, key string) {
	per, _ := strconv.Atoi(r.URL.Query().Get("per_page"))
	page, _ := strconv.Atoi(r.URL.Query().Get("page"))
	if per <= 0 {
		per = 30
	}
	if page <= 0 {
		page = 1
	}
	s.setLink(w, r, page, (len(items)+per-1)/per)
	lo, hi := min((page-1)*per, len(items)), min(page*per, len(items))
	if key == "" {
		s.write(w, r, items[lo:hi])
		return
	}
	s.write(w, r, map[string]any{"total_count": len(items), key: items[lo:hi]})
}

// setLink adds the RFC 8288 Link header GitHub pages its lists with. A list of
// one page has none.
func (s *Server) setLink(w http.ResponseWriter, r *http.Request, page, last int) {
	var links []string
	add := func(rel string, page int) {
		u := *r.URL
		u.Scheme, u.Host = "http", r.Host
		q := u.Query()
		q.Set("page", strconv.Itoa(page))
		u.RawQuery = q.Encode()
		links = append(links, fmt.Sprintf(`<%s>; rel="%s"`, &u, rel))
	}
	if page > 1 {
		add("prev", page-1)
	}
	if page < last {
		add("next", page+1)
		add("last", last)
	}
	if page > 1 {
		add("first", 1)
	}
	if len(links) > 0 {
		w.Header().Set("Link", strings.Join(links, ", "))
	}
}

// write serves v as JSON with an ETag. It answers 304, and reports false,
// when the ETag matches.
func (s *Server) write(w http.ResponseWriter, r *http.Request, v any) bool {
	body, _ := json.Marshal(v)
	sum := sha256.Sum256(body)
	etag := `"` + hex.EncodeToString(sum[:8]) + `"`
	unchanged := r.Header.Get("If-None-Match") == etag
	cost := 1
	if unchanged {
		cost = 0
	}
	if !s.charge(w, cost) {
		return true
	}
	if unchanged {
		// A 304 need not repeat the Link header (RFC 9110, section 15.4.5).
		w.Header().Del("Link")
		s.notModified++
		w.WriteHeader(http.StatusNotModified)
		return false
	}
	s.full++
	w.Header().Set("ETag", etag)
	w.Header().Set("Content-Type", "application/json")
	w.Write(body)
	return true
}
