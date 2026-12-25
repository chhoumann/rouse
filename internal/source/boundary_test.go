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

	"github.com/chhoumann/rouse/internal/diagnostic"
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

// A poll error quotes as much of an upstream's answer as any other error keeps,
// and never half a character or part of a secret.
func TestPollErrorKeepsTheSharedDiagnosticBound(t *testing.T) {
	t.Parallel()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		io.WriteString(w, "pw "+r.URL.Query().Get("pwd")+" page "+r.URL.Query().Get("page")+" "+strings.Repeat("€", 500)+" the cause "+strings.Repeat("€", 5000))
	}))
	defer srv.Close()
	_, _, err := NewFetcher(time.Now).Get(t.Context(), (*Cache)(nil).Next(), srv.URL+"/x?pwd=abc&page=second", nil)
	var se *StatusError
	if !errors.As(err, &se) {
		t.Fatal(err)
	}
	if !strings.HasPrefix(se.Body, "pw [redacted] page second €") || !strings.Contains(se.Body, " the cause ") ||
		!strings.HasSuffix(se.Body, "€"+diagnostic.Truncated) || len(se.Body) > diagnostic.Max || !strings.HasSuffix(se.URL, "/x?pwd=[redacted]&page=second") {
		t.Errorf("%s: %d bytes: %.60s", se.URL, len(se.Body), se.Body)
	}
}

type unread struct{ t *testing.T }

func (u unread) Read([]byte) (int, error) { u.t.Error("the body was read"); return 0, io.EOF }

// Anyone may post to a signed route. Only a request that carries what could be a
// signature costs the memory to check it.
func TestNoBodyIsReadWithoutASignature(t *testing.T) {
	t.Setenv("HOOK_SECRET", "s3cret")
	r, err := NewRoute(RouteSpec{Auth: Auth{Type: "hmac-sha256", Header: "X-Signature", Prefix: "sha256=", SecretEnv: "HOOK_SECRET"}, Subject: "x", Fields: map[string]string{"a": "a"}})
	if err != nil {
		t.Fatal(err)
	}
	valid := strings.Repeat("ab", 32)
	for name, sig := range map[string]string{
		"missing": "", "no prefix": valid, "another prefix": "sha1=" + valid, "prefix only": "sha256=", "not hex": "sha256=" + strings.Repeat("zz", 32),
		"short": "sha256=" + valid[2:], "long": "sha256=" + valid + "ab", "odd": "sha256=" + valid[1:],
	} {
		req := httptest.NewRequest("POST", "/hooks/x", unread{t})
		if sig != "" {
			req.Header.Set("X-Signature", sig)
		}
		if _, err := r.ParseRequest(httptest.NewRecorder(), req); !errors.Is(err, ErrUnauthorized) {
			t.Errorf("%s: %v", name, err)
		}
	}
	req := httptest.NewRequest("POST", "/hooks/x", strings.NewReader("{}"))
	req.Header.Set("X-Signature", "sha256="+valid)
	if _, err := r.ParseRequest(httptest.NewRecorder(), req); !errors.Is(err, ErrUnauthorized) {
		t.Errorf("a wrong signature: %v", err)
	}
}
