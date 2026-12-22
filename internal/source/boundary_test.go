package source

import (
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// An endpoint that dates its reset in epoch milliseconds, or lies, must not
// silence its watch for millennia.
func TestRateLimitWaitIsBounded(t *testing.T) {
	now := time.Date(2026, 12, 22, 0, 0, 0, 0, time.UTC)
	for name, header := range map[string]map[string]string{
		"reset in milliseconds":  {"X-RateLimit-Remaining": "0", "X-RateLimit-Reset": "1797897600000"},
		"reset past int64 range": {"X-RateLimit-Remaining": "0", "X-RateLimit-Reset": "9223372036854775807"},
		"retry-after seconds":    {"Retry-After": "9000000000"},
		"retry-after date":       {"Retry-After": "Fri, 31 Dec 9999 23:59:59 GMT"},
	} {
		t.Run(name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				for k, v := range header {
					w.Header().Set(k, v)
				}
				w.WriteHeader(http.StatusTooManyRequests)
			}))
			defer srv.Close()
			f := NewFetcher(10*time.Second, func() time.Time { return now })
			_, _, err := PollJSON(ctx, f, &Cache{}, srv.URL, nil, map[string]string{"a": "a"})
			var rl *RateLimitError
			if !errors.As(err, &rl) {
				t.Fatalf("err = %v, want a rate limit", err)
			}
			if wait := rl.Until.Sub(now); wait != 24*time.Hour {
				t.Errorf("the watch waits until %v, want it to ask again a day later", rl.Until)
			}
		})
	}
}

// Loopback keeps other hosts out, but any web page the user opens can post to
// it. A browser always sends Origin with a POST, and webhook senders do not.
func TestOpenRouteRefusesABrowser(t *testing.T) {
	t.Setenv("HOOK_SECRET", "k")
	parse := func(auth Auth, header http.Header) error {
		r, err := NewRoute(RouteSpec{Auth: auth, Subject: "x", Fields: map[string]string{"a": "a"}})
		if err != nil {
			t.Fatal(err)
		}
		req := httptest.NewRequest(http.MethodPost, "/hooks/x", strings.NewReader(`{"a":1}`))
		req.Header = header
		_, err = r.ParseRequest(httptest.NewRecorder(), req)
		return err
	}
	for _, origin := range []string{"https://evil.example", "null", "http://127.0.0.1:7979"} {
		if err := parse(Auth{Type: "none"}, http.Header{"Origin": {origin}}); !errors.Is(err, ErrUnauthorized) {
			t.Errorf("an open route took a browser's POST from origin %q: err = %v", origin, err)
		}
	}
	if err := parse(Auth{Type: "none"}, http.Header{}); err != nil {
		t.Errorf("an open route refused a plain sender: %v", err)
	}
	if err := parse(Auth{Type: "bearer", SecretEnv: "HOOK_SECRET"}, http.Header{"Origin": {"https://app.example"}, "Authorization": {"Bearer k"}}); err != nil {
		t.Errorf("an authenticated sender with an Origin was refused: %v", err)
	}
}

func TestPollErrorsHideCredentialsInTheFormTheServerSawThem(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
		io.WriteString(w, "invalid key "+r.URL.Query().Get("api_key")+", got "+r.Header.Get("Authorization"))
	}))
	defer srv.Close()
	raw := strings.Replace(srv.URL, "http://", "http://alice:hunter2hunter2@", 1) + "/x?api_key=abcd1234efgh"
	_, _, err := PollJSON(ctx, fetcher(), &Cache{}, raw, nil, map[string]string{"a": "a"})
	if err == nil {
		t.Fatal("401 accepted")
	}
	for what, secret := range map[string]string{
		"query value":          "abcd1234efgh",
		"basic auth for alice": "YWxpY2U6aHVudGVyMmh1bnRlcjI=",
	} {
		if strings.Contains(err.Error(), secret) {
			t.Errorf("error quotes the %s: %q", what, err)
		}
	}
}
