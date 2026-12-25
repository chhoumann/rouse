package api

import (
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// How long an answer may take is up to the caller's context, not the client.
func TestOnlyTheCallersContextEndsARequest(t *testing.T) {
	for name, c := range map[string]*Client{"url": NewClient("http://rouse", "", ""), "socket": NewClient("", "", "/nowhere")} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c.http.Transport = roundTripFunc(func(r *http.Request) (*http.Response, error) {
					select {
					case <-time.After(10 * time.Minute):
						return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(`{"version":"slow"}`)), Header: http.Header{}, Request: r}, nil
					case <-r.Context().Done():
						return nil, r.Context().Err()
					}
				})
				if st, err := c.Status(t.Context()); err != nil || st.Version != "slow" {
					t.Errorf("an answer after 10 minutes: %+v, %v", st, err)
				}
				ctx, cancel := context.WithTimeout(t.Context(), time.Second)
				defer cancel()
				began := time.Now()
				if _, err := c.Status(ctx); err == nil || time.Since(began) != time.Second {
					t.Errorf("a context of 1s ended the request after %s: %v", time.Since(began), err)
				}
			})
		})
	}
}

func TestRedirectsEndAtALoopNotACount(t *testing.T) {
	t.Parallel()
	hits := 0
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits++
		n, _ := strconv.Atoi(r.URL.Query().Get("n"))
		switch {
		case r.URL.Path == "/api/v1/routes": // A loop.
			http.Redirect(w, r, "/loop", http.StatusTemporaryRedirect)
		case r.URL.Path == "/loop":
			http.Redirect(w, r, "/api/v1/routes", http.StatusTemporaryRedirect)
		case r.Method == http.MethodDelete:
			http.Redirect(w, r, "http://other.invalid/", http.StatusTemporaryRedirect)
		case r.Method == http.MethodPost: // See the answer at the same URL.
			http.Redirect(w, r, r.URL.Path, http.StatusSeeOther)
		case n < 15 && r.URL.Path == "/api/v1/status":
			http.Redirect(w, r, "/api/v1/status?n="+strconv.Itoa(n+1), http.StatusTemporaryRedirect)
		default:
			io.WriteString(w, `{"version":"end","id":"w_1"}`)
		}
	})
	srv := httptest.NewServer(handler)
	defer srv.Close()
	dir, err := os.MkdirTemp("", "rouse") // A socket's path must be short.
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	socket := filepath.Join(dir, "s")
	ln, err := net.Listen("unix", socket)
	if err != nil {
		t.Fatal(err)
	}
	unix := &http.Server{Handler: handler}
	go unix.Serve(ln)
	defer unix.Close()
	for name, c := range map[string]*Client{"url": NewClient(srv.URL, "", ""), "socket": NewClient("", "", socket)} {
		if st, err := c.Status(t.Context()); err != nil || st.Version != "end" {
			t.Errorf("%s: 15 redirects: %+v, %v", name, st, err)
		}
		hits = 0
		if _, err := c.Routes(t.Context()); err == nil || !strings.Contains(err.Error(), "loop") || hits != 2 {
			t.Errorf("%s: a loop took %d requests: %v", name, hits, err)
		}
		if w, err := c.AddWatch(t.Context(), WatchSpec{}, AddWatchOptions{}); err != nil || w.ID != "w_1" {
			t.Errorf("%s: a POST answered at its own URL: %+v, %v", name, w, err)
		}
		if err := c.DeleteWatch(t.Context(), "w_1"); err == nil || !strings.Contains(err.Error(), "another origin") {
			t.Errorf("%s: a redirect to another origin: %v", name, err)
		}
	}
}

func TestOutageAfter(t *testing.T) {
	t.Parallel()
	for in, want := range map[string]OutageAfter{"3": {Failures: 3}, `"3"`: {Failures: 3}, `"90s"`: {For: 90 * time.Second}} {
		var got OutageAfter
		if err := json.Unmarshal([]byte(in), &got); err != nil || got != want {
			t.Errorf("%s: %+v, %v", in, got, err)
		}
		raw, err := json.Marshal(got)
		var again OutageAfter
		if err != nil || json.Unmarshal(raw, &again) != nil || again != want {
			t.Errorf("%s came back as %s, %+v", in, raw, again)
		}
	}
	for _, in := range []string{"0", "-1", "1.5", `""`, `"0s"`, `"-1m"`, `"soon"`, "true"} {
		if err := json.Unmarshal([]byte(in), new(OutageAfter)); err == nil {
			t.Errorf("%s was accepted", in)
		}
	}
}
