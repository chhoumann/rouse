package api

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
)

// net/http keeps Authorization across ports, subdomains and a drop to plain
// http, and a 307 repeats the body, which can hold a watch's headers.
func TestClientNeverCarriesTheTokenToAnotherOrigin(t *testing.T) {
	var auth, body string
	other := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		auth, body = r.Header.Get("Authorization"), string(b)
		io.WriteString(w, "{}")
	}))
	defer other.Close()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/v1/status" {
			http.Redirect(w, r, "/moved", http.StatusTemporaryRedirect)
			return
		}
		if r.URL.Path == "/moved" {
			io.WriteString(w, `{"version":"v1"}`)
			return
		}
		http.Redirect(w, r, other.URL, http.StatusTemporaryRedirect)
	}))
	defer srv.Close()
	c := NewClient(srv.URL, "t0ken", "")
	_, err := c.AddWatch(context.Background(), WatchSpec{Kind: "http.json", Headers: map[string]string{"Authorization": "Bearer upstream"}}, AddWatchOptions{})
	if err == nil || auth != "" || body != "" {
		t.Errorf("a redirect carried the request to another origin: err %v, Authorization %q, body %q", err, auth, body)
	}
	if st, err := c.Status(context.Background()); err != nil || st.Version != "v1" {
		t.Errorf("a redirect within the origin no longer works: %+v, %v", st, err)
	}
}
