// Package fakegithub is an in-memory GitHub REST API for tests. It serves the
// endpoints rouse polls, with real ETag / 304 behavior and pagination.
package fakegithub

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"hash/fnv"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
)

// Check is a check run or a workflow run. A workflow run without a
// WorkflowID gets one derived from its name.
type Check struct {
	Name       string
	Status     string
	Conclusion string
	WorkflowID int64
	RunNumber  int64
	RunAttempt int64
}

type Status struct {
	Context, State string
}

type Comment struct {
	ID    int64
	User  string
	Body  string
	State string
}

type PR struct {
	State          string
	Merged         bool
	MergeableState string
	HeadSHA        string
	CheckRuns      []Check
	Statuses       []Status
	WorkflowRuns   []Check
	Comments       []Comment
	Reviews        []Comment
}

type Issue struct {
	State     string
	Labels    []string
	Assignees []string
	Comments  []Comment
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
	prs         map[string]*PR
	issues      map[string]*Issue
	runs        map[string]*Run
	commits     map[string]commit
	fail        string
	pullFetches int
	pull304s    int
	notModified int
}

func New() *Server {
	s := &Server{prs: map[string]*PR{}, issues: map[string]*Issue{}, runs: map[string]*Run{}, commits: map[string]commit{}}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /repos/{o}/{r}/pulls/{n}", s.pull)
	mux.HandleFunc("GET /repos/{o}/{r}/pulls/{n}/reviews", s.prList(func(p *PR) []any { return comments(p.Reviews) }))
	mux.HandleFunc("GET /repos/{o}/{r}/pulls/{n}/comments", s.prList(func(*PR) []any { return []any{} }))
	mux.HandleFunc("GET /repos/{o}/{r}/issues/{n}/comments", s.issueComments)
	mux.HandleFunc("GET /repos/{o}/{r}/issues/{n}", s.issue)
	mux.HandleFunc("GET /repos/{o}/{r}/commits/{sha}/check-runs", s.commitList("check_runs", func(c commit) []any { return checkRuns(c.checkRuns) }))
	mux.HandleFunc("GET /repos/{o}/{r}/commits/{sha}/status", s.commitList("statuses", func(c commit) []any { return statuses(c.statuses) }))
	mux.HandleFunc("GET /repos/{o}/{r}/actions/runs", s.commitList("workflow_runs", func(c commit) []any { return workflowRuns(c.workflowRuns) }))
	mux.HandleFunc("GET /repos/{o}/{r}/actions/runs/{n}", s.run)
	s.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.mu.Lock()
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

func (s *Server) SetPR(ref string, edit func(*PR)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.prs[ref] == nil {
		s.prs[ref] = &PR{State: "open", MergeableState: "clean"}
	}
	p := s.prs[ref]
	edit(p)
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

func (s *Server) prList(list func(*PR) []any) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		s.mu.Lock()
		defer s.mu.Unlock()
		p := s.prs[ref(r)]
		if p == nil {
			http.NotFound(w, r)
			return
		}
		s.writePage(w, r, list(p), "")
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
		id := c.WorkflowID
		if id == 0 {
			h := fnv.New32a()
			h.Write([]byte(c.Name))
			id = int64(h.Sum32())
		}
		out = append(out, map[string]any{"name": c.Name, "status": c.Status, "conclusion": c.Conclusion,
			"workflow_id": id, "run_number": c.RunNumber, "run_attempt": max(c.RunAttempt, 1)})
	}
	return out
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
		m := map[string]any{"id": c.ID, "body": c.Body, "user": map[string]any{"login": c.User}}
		if c.State != "" {
			m["state"] = c.State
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
	lo, hi := min((page-1)*per, len(items)), min(page*per, len(items))
	if key == "" {
		s.write(w, r, items[lo:hi])
		return
	}
	s.write(w, r, map[string]any{"total_count": len(items), key: items[lo:hi]})
}

// write serves v as JSON with an ETag. It answers 304, and reports false,
// when the ETag matches.
func (s *Server) write(w http.ResponseWriter, r *http.Request, v any) bool {
	body, _ := json.Marshal(v)
	sum := sha256.Sum256(body)
	etag := `"` + hex.EncodeToString(sum[:8]) + `"`
	if r.Header.Get("If-None-Match") == etag {
		s.notModified++
		w.WriteHeader(http.StatusNotModified)
		return false
	}
	w.Header().Set("ETag", etag)
	w.Header().Set("Content-Type", "application/json")
	w.Write(body)
	return true
}
