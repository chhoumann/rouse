// Package fakegithub is an in-memory GitHub REST API for tests. It serves the
// endpoints rouse polls, with real ETag / 304 behavior and pagination.
package fakegithub

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
)

// Check is a check run or workflow run.
type Check struct {
	Name       string `json:"name"`
	Status     string `json:"status"`
	Conclusion string `json:"conclusion,omitempty"`
}

// Comment is an issue comment, review comment, or review.
type Comment struct {
	ID    int64  `json:"id"`
	User  string `json:"-"`
	Body  string `json:"body"`
	State string `json:"state,omitempty"`
}

// PR is a pull request and everything rouse reads about it.
type PR struct {
	State          string
	Merged         bool
	MergeableState string
	HeadSHA        string
	CheckRuns      []Check
	WorkflowRuns   []Check
	Comments       []Comment
	Reviews        []Comment
}

// Issue is an issue.
type Issue struct {
	State     string
	Labels    []string
	Assignees []string
	Comments  []Comment
}

// Run is a workflow run.
type Run struct {
	Status, Conclusion, HeadSHA string
}

// commit holds the checks attached to one commit. GitHub keeps them per
// commit, so a poll that read the old head still finds its checks after a push.
type commit struct {
	checkRuns, workflowRuns []Check
}

// Server is a fake GitHub API.
type Server struct {
	*httptest.Server
	mu          sync.Mutex
	prs         map[string]*PR // "owner/repo#n"
	issues      map[string]*Issue
	runs        map[string]*Run
	commits     map[string]commit // sha -> checks, kept after the head moves on
	pullFetches int
	notModified int
}

// New starts a fake GitHub API. Close it when done.
func New() *Server {
	s := &Server{prs: map[string]*PR{}, issues: map[string]*Issue{}, runs: map[string]*Run{}, commits: map[string]commit{}}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /repos/{o}/{r}/pulls/{n}", s.pull)
	mux.HandleFunc("GET /repos/{o}/{r}/pulls/{n}/reviews", s.prList(func(p *PR) any { return comments(p.Reviews) }))
	mux.HandleFunc("GET /repos/{o}/{r}/pulls/{n}/comments", s.prList(func(*PR) any { return []any{} }))
	mux.HandleFunc("GET /repos/{o}/{r}/issues/{n}/comments", s.issueComments)
	mux.HandleFunc("GET /repos/{o}/{r}/issues/{n}", s.issue)
	mux.HandleFunc("GET /repos/{o}/{r}/commits/{sha}/check-runs", s.checkRuns)
	mux.HandleFunc("GET /repos/{o}/{r}/commits/{sha}/status", func(w http.ResponseWriter, r *http.Request) {
		s.mu.Lock()
		defer s.mu.Unlock()
		s.write(w, r, map[string]any{"statuses": []any{}})
	})
	mux.HandleFunc("GET /repos/{o}/{r}/actions/runs", s.workflowRuns)
	mux.HandleFunc("GET /repos/{o}/{r}/actions/runs/{n}", s.run)
	s.Server = httptest.NewServer(mux)
	return s
}

// SetPR creates or edits a pull request under the lock.
func (s *Server) SetPR(ref string, edit func(*PR)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.prs[ref] == nil {
		s.prs[ref] = &PR{State: "open", MergeableState: "clean"}
	}
	p := s.prs[ref]
	edit(p)
	s.commits[p.HeadSHA] = commit{checkRuns: p.CheckRuns, workflowRuns: p.WorkflowRuns}
}

// SetIssue creates or edits an issue under the lock.
func (s *Server) SetIssue(ref string, edit func(*Issue)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.issues[ref] == nil {
		s.issues[ref] = &Issue{State: "open"}
	}
	edit(s.issues[ref])
}

// SetRun creates or edits a workflow run under the lock.
func (s *Server) SetRun(ref string, edit func(*Run)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.runs[ref] == nil {
		s.runs[ref] = &Run{Status: "queued"}
	}
	edit(s.runs[ref])
}

// PullFetches counts requests for pull request objects, one per PR poll.
func (s *Server) PullFetches() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.pullFetches
}

// NotModified counts 304 responses.
func (s *Server) NotModified() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.notModified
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
	s.write(w, r, map[string]any{
		"state": p.State, "merged": p.Merged, "mergeable_state": p.MergeableState,
		"head": map[string]any{"sha": p.HeadSHA},
	})
}

func (s *Server) prList(list func(*PR) any) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		s.mu.Lock()
		defer s.mu.Unlock()
		p := s.prs[ref(r)]
		if p == nil {
			http.NotFound(w, r)
			return
		}
		s.writePage(w, r, list(p))
	}
}

func (s *Server) issueComments(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if p := s.prs[ref(r)]; p != nil {
		s.writePage(w, r, comments(p.Comments))
		return
	}
	if i := s.issues[ref(r)]; i != nil {
		s.writePage(w, r, comments(i.Comments))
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

func (s *Server) checkRuns(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	defer s.mu.Unlock()
	runs := s.commits[r.PathValue("sha")].checkRuns
	if runs == nil {
		runs = []Check{}
	}
	s.write(w, r, map[string]any{"check_runs": runs})
}

func (s *Server) workflowRuns(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	defer s.mu.Unlock()
	runs := s.commits[r.URL.Query().Get("head_sha")].workflowRuns
	if runs == nil {
		runs = []Check{}
	}
	s.write(w, r, map[string]any{"workflow_runs": runs})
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

func comments(list []Comment) []any {
	out := []any{}
	for _, c := range list {
		m := map[string]any{"id": c.ID, "body": c.Body, "user": map[string]any{"login": c.User}}
		if c.State != "" {
			m["state"] = c.State
		}
		out = append(out, m)
	}
	return out
}

// writePage serves one page of a list per the per_page and page parameters.
func (s *Server) writePage(w http.ResponseWriter, r *http.Request, list any) {
	items := list.([]any)
	per, _ := strconv.Atoi(r.URL.Query().Get("per_page"))
	page, _ := strconv.Atoi(r.URL.Query().Get("page"))
	if per <= 0 {
		per = 30
	}
	if page <= 0 {
		page = 1
	}
	lo, hi := min((page-1)*per, len(items)), min(page*per, len(items))
	s.write(w, r, items[lo:hi])
}

// write serves v as JSON with an ETag, answering 304 when it matches.
func (s *Server) write(w http.ResponseWriter, r *http.Request, v any) {
	body, _ := json.Marshal(v)
	sum := sha256.Sum256(body)
	etag := `"` + hex.EncodeToString(sum[:8]) + `"`
	if r.Header.Get("If-None-Match") == etag {
		s.notModified++
		w.WriteHeader(http.StatusNotModified)
		return
	}
	w.Header().Set("ETag", etag)
	w.Header().Set("Content-Type", "application/json")
	w.Write(body)
}
