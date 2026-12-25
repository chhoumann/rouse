package source

import (
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"
)

// A poll waits as long as the upstream asks. A time no timestamp can hold, as
// from a reset in epoch milliseconds, is no time, so it does not silence the
// watch for millennia.
func TestRateLimitHonorsEveryValidWait(t *testing.T) {
	now := time.Date(2026, 12, 22, 0, 0, 0, 0, time.UTC)
	twoDays := now.Add(48 * time.Hour)
	for name, tc := range map[string]struct {
		status int
		header map[string]string
		want   time.Time
	}{
		"retry-after 48h":         {429, map[string]string{"Retry-After": "172800"}, twoDays},
		"retry-after 48h date":    {429, map[string]string{"Retry-After": "Thu, 24 Dec 2026 00:00:00 GMT"}, twoDays},
		"reset in 48h":            {403, map[string]string{"X-RateLimit-Remaining": "0", "X-RateLimit-Reset": strconv.FormatInt(twoDays.Unix(), 10)}, twoDays},
		"past a time.Duration":    {429, map[string]string{"Retry-After": "10000000000"}, time.Unix(now.Unix()+10000000000, 0)},
		"last date":               {429, map[string]string{"Retry-After": "Fri, 31 Dec 9999 23:59:59 GMT"}, time.Unix(maxUnix, 0)},
		"seconds past year 9999":  {429, map[string]string{"Retry-After": "253402300799"}, time.Time{}},
		"seconds of max int64":    {429, map[string]string{"Retry-After": "9223372036854775807"}, time.Time{}},
		"seconds past int64":      {429, map[string]string{"Retry-After": "99999999999999999999"}, time.Time{}},
		"negative seconds":        {429, map[string]string{"Retry-After": "-5"}, time.Time{}},
		"reset in milliseconds":   {403, map[string]string{"X-RateLimit-Remaining": "0", "X-RateLimit-Reset": "1797897600000"}, time.Time{}},
		"reset at max int64":      {403, map[string]string{"X-RateLimit-Remaining": "0", "X-RateLimit-Reset": "9223372036854775807"}, time.Time{}},
		"invalid wait then reset": {429, map[string]string{"Retry-After": "soon", "X-RateLimit-Remaining": "0", "X-RateLimit-Reset": strconv.FormatInt(twoDays.Unix(), 10)}, twoDays},
	} {
		t.Run(name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				for k, v := range tc.header {
					w.Header().Set(k, v)
				}
				w.WriteHeader(tc.status)
			}))
			defer srv.Close()
			f := NewFetcher(func() time.Time { return now })
			_, _, err := PollJSON(ctx, f, &Cache{}, srv.URL, nil, map[string]string{"a": "a"})
			var rl *RateLimitError
			if !errors.As(err, &rl) {
				t.Fatalf("err = %v, want a rate limit", err)
			}
			if !rl.Until.Equal(tc.want) {
				t.Errorf("the watch waits until %v, want %v", rl.Until, tc.want)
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
