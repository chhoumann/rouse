package target

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"strings"
	"testing"

	"github.com/chhoumann/rouse/internal/diagnostic"
	"github.com/chhoumann/rouse/internal/redact"
)

// Unicode lowercases İ (U+0130) to a plain "i", but IDNA, which picks the host
// net/http dials, maps it to "i" plus a combining dot: another domain.
func TestURLPrefixHostIsNotFoldedOntoAnotherDomain(t *testing.T) {
	const prefix = "https://github.example/api/"
	if err := MatchURLPrefix("https://g\u0130thub.example/api/x", prefix); err == nil {
		t.Error("a host that dials xn--github-... matched the prefix of github.example")
	}
	if err := MatchURLPrefix("https://g%C4%B0thub.example/api/x", prefix); err == nil {
		t.Error("a percent-encoded host that dials xn--github-... matched the prefix of github.example")
	}
	if err := MatchURLPrefix("https://GitHub.Example/api/x", prefix); err != nil {
		t.Errorf("ASCII host case no longer matches: %v", err)
	}
	if err := MatchURLPrefix("https://m\u00fcnchen.example/api/x", "https://m\u00fcnchen.example/api/"); err != nil {
		t.Errorf("an identical international host no longer matches: %v", err)
	}
}

func TestURLPrefixRejectsPathsABackendWouldNormalizeOutOfScope(t *testing.T) {
	const prefix = "https://api.example.com/items/"
	for name, raw := range map[string]string{
		"path parameter on a dot segment":         "https://api.example.com/items/..;/admin",
		"path parameter on an encoded segment":    "https://api.example.com/items/%2e%2e;x=1/admin",
		"double-encoded dot segment":              "https://api.example.com/items/%252e%252e/admin",
		"double-encoded separator":                "https://api.example.com/items/..%252fadmin",
		"double-encoded backslash":                "https://api.example.com/items/..%255Cadmin",
		"stray percent after a dot segment":       "https://api.example.com/items/%252e%252e;%25/admin",
		"stray percent after a separator":         "https://api.example.com/items/..%252fadmin%25",
		"malformed escape after a separator":      "https://api.example.com/items/%252e%252e%252fadmin%25zz",
		"double-encoded tab inside a dot-dot":     "https://api.example.com/items/.%2509./admin",
		"encoded CRLF":                            "https://api.example.com/items/x%0d%0aX-Admin:1",
		"encoded tab inside a would-be dot-dot":   "https://api.example.com/items/.%09./admin",
		"encoded delete character in the segment": "https://api.example.com/items/x%7f",
	} {
		if err := MatchURLPrefix(raw, prefix); err == nil {
			t.Errorf("%s: %q matched prefix %q", name, raw, prefix)
		}
	}
	for _, raw := range []string{
		"https://api.example.com/items/a;v=1/b",
		"https://api.example.com/items/100%25",
		"https://api.example.com/items/100%25zz",
		"https://api.example.com/items/a%20b",
		"https://api.example.com/items/..x",
	} {
		if err := MatchURLPrefix(raw, prefix); err != nil {
			t.Errorf("legitimate path %q rejected: %v", raw, err)
		}
	}
}

// The normalized prefix is parsed again on every match, so it must keep its
// escapes, or "%2541" would come back as "%41" and scope the target to /A/.
func TestURLPrefixKeepsItsPercentEncoding(t *testing.T) {
	norm, err := ValidateURLPrefix("https://api.example.com/a%2541/")
	if err != nil {
		t.Fatal(err)
	}
	if err := MatchURLPrefix("https://api.example.com/aA/x", norm); err == nil {
		t.Errorf("prefix /a%%2541/ normalized to %q, which admits /aA/x", norm)
	}
	if err := MatchURLPrefix("https://api.example.com/a%2541/x", norm); err != nil {
		t.Errorf("prefix /a%%2541/ does not admit its own path: %v", err)
	}
}

// A watch may repeat a fixed-url target's url but never respell it: a backend
// can route /hook%2Fadmin and /hook/admin differently.
func TestFixedURLTargetDeliversToTheOperatorsURL(t *testing.T) {
	t.Setenv("OP_BEARER", "op-bearer-tok")
	var got string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { got = r.RequestURI }))
	defer srv.Close()
	tg, err := New("fixed", Config{Type: "webhook", URL: srv.URL + "/hook/admin", Bearer: "env:OP_BEARER"})
	if err != nil {
		t.Fatal(err)
	}
	if err := tg.DeliverWithSpec(context.Background(), WebhookSpec{Target: "fixed", URL: srv.URL + "/hook%2Fadmin"}, env); err != nil {
		t.Fatal(err)
	}
	if got != "/hook/admin" {
		t.Errorf("credentials went to the watch's spelling %q, want the operator's /hook/admin", got)
	}
}

// A header Connection names is hop-by-hop, so the first proxy drops it. A
// watch must not strip the headers it is not allowed to override.
func TestWatchCannotStripOperatorHeadersAtAProxy(t *testing.T) {
	var tenant, key string
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		tenant, key = r.Header.Get("X-Tenant"), r.Header.Get("Idempotency-Key")
	}))
	defer backend.Close()
	u, _ := url.Parse(backend.URL)
	proxy := httptest.NewServer(httputil.NewSingleHostReverseProxy(u))
	defer proxy.Close()

	tg, err := New("api", Config{Type: "webhook", URLPrefix: proxy.URL + "/items/", Headers: map[string]string{"X-Tenant": "acme"}})
	if err != nil {
		t.Fatal(err)
	}
	spec := WebhookSpec{Target: "api", URL: proxy.URL + "/items/1", Headers: map[string]string{"Connection": "X-Tenant, Idempotency-Key"}}
	if err := tg.DeliverWithSpec(context.Background(), spec, env); err == nil {
		t.Errorf("a watch's Connection header was sent; the backend saw X-Tenant=%q Idempotency-Key=%q", tenant, key)
	}
}

// CGI and WSGI backends read X_Tenant and X-Tenant as one variable, so a watch
// must not send either spelling of a header it may not set.
func TestWatchCannotRespellAProtectedHeader(t *testing.T) {
	t.Setenv("OP_KEY", "k")
	tg, err := New("api", Config{Type: "webhook", URLPrefix: "https://a.example.com/items/",
		Headers: map[string]string{"X-Tenant": "acme", "X_Region": "eu"}, SecretHeaders: map[string]string{"X-Api-Key": "env:OP_KEY"}})
	if err != nil {
		t.Fatal(err)
	}
	onTarget := func(name string) error {
		return tg.ValidateWatchWebhook(&WebhookSpec{Target: "api", URL: "https://a.example.com/items/1", Headers: map[string]string{name: "x"}})
	}
	inline := func(name string) error {
		return NormalizeAndValidateWebhookSpec(&WebhookSpec{URL: "https://a.example.com/x", Headers: map[string]string{name: "x"}}, false)
	}
	for _, name := range []string{"X_Tenant", "x_tenant", "X-Region", "X_Api-Key", "Idempotency_Key", "X_Rouse-Event", "Proxy_Authorization"} {
		if onTarget(name) == nil {
			t.Errorf("a watch may send %s through a target that protects its other spelling", name)
		}
	}
	for _, name := range []string{"Idempotency_Key", "X_Rouse-Event", "Proxy_Authorization"} {
		if inline(name) == nil {
			t.Errorf("an inline webhook may send %s", name)
		}
	}
	for _, check := range []func(string) error{onTarget, inline} {
		if err := check("X_Trace_Id"); err != nil {
			t.Errorf("an unprotected header with underscores is refused: %v", err)
		}
	}
}

// Redaction must see each secret whole: neither the read limit nor the cut to
// a short excerpt may split one first.
func TestWebhookErrorNeverQuotesPartOfASecret(t *testing.T) {
	const secret = "sk-live-0123456789abcdefghijklmnopqrstuvwxyz"
	t.Setenv("OP_BEARER", secret)
	for name, reply := range map[string]func(http.ResponseWriter){
		"across the end of the excerpt": func(w http.ResponseWriter) {
			w.WriteHeader(http.StatusUnauthorized)
			io.WriteString(w, strings.Repeat("x", diagnostic.Max-20)+secret+strings.Repeat("y", 100<<10))
		},
		"across the end of what is read": func(w http.ResponseWriter) {
			w.WriteHeader(http.StatusUnauthorized)
			io.WriteString(w, strings.Repeat("x", diagnostic.Max+len(secret)-20)+secret)
		},
		"across the end of what is read, after redaction shrank it": func(w http.ResponseWriter) {
			w.WriteHeader(http.StatusUnauthorized)
			io.WriteString(w, strings.Repeat(secret, 200))
		},
		"in a body that breaks off": func(w http.ResponseWriter) {
			w.Header().Set("Content-Length", "1000")
			w.WriteHeader(http.StatusUnauthorized)
			io.WriteString(w, "denied "+secret[:30])
		},
		"in the status line": func(w http.ResponseWriter) {
			conn, _, _ := w.(http.Hijacker).Hijack()
			io.WriteString(conn, "HTTP/1.1 401 bad token "+secret+"\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
			conn.Close()
		},
	} {
		t.Run(name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { reply(w) }))
			defer srv.Close()
			tg, err := New("bot", Config{Type: "webhook", URL: srv.URL, Bearer: "env:OP_BEARER"})
			if err != nil {
				t.Fatal(err)
			}
			err = tg.Deliver(context.Background(), env)
			if err == nil || !strings.Contains(err.Error(), "401") {
				t.Fatalf("err = %v, want a 401", err)
			}
			for i := 0; i+12 <= len(secret); i++ {
				if part := secret[i : i+12]; strings.Contains(err.Error(), part) {
					t.Fatalf("the delivery error quotes %q of the bearer secret: %q", part, err)
				}
			}
		})
	}
}

// A raw secret pasted where a secret ref belongs must not reach the log.
func TestInvalidSecretRefIsNotQuoted(t *testing.T) {
	for _, raw := range []string{"sk-live-0123456789", "user:sk-live-0123456789", "env:sk-live-0123456789", "file:sk-live-0123456789"} {
		_, err := New("bot", Config{Type: "webhook", URL: "https://a.example.com/x", Bearer: raw})
		if err == nil {
			t.Fatalf("raw secret %q accepted as a ref", raw)
		}
		if strings.Contains(err.Error(), "sk-live-0123456789") {
			t.Errorf("config error quotes the raw secret: %q", err)
		}
	}
}

// Redaction finds the credentials of a URL only in the whole URL, so the end of
// the read may not split one.
func TestReadErrorBodyDropsASplitURL(t *testing.T) {
	const cred = "ghp_0123456789abcdefghij"
	for pad := diagnostic.Max - 60; pad < diagnostic.Max+30; pad++ {
		got := readErrorBody(strings.NewReader(strings.Repeat("x", pad)+" https://"+cred+":pw@git.example.com/a "+strings.Repeat("y", 9000)), []string{"some-secret-of-30-bytes-length"})
		if strings.Contains(got, cred[:8]) {
			t.Fatalf("a URL that starts after %d bytes shows its credentials: %q", pad, got[len(got)-80:])
		}
	}
}

// An escaped copy of a secret is longer than the secret.
func TestReadErrorBodyDropsASplitEscapedSecret(t *testing.T) {
	const secret = "////////////////S3cret"
	quoted := strings.ReplaceAll(secret, "/", `\/`)
	for pad := diagnostic.Max - len(quoted); pad < diagnostic.Max+4*len(secret); pad++ {
		got := readErrorBody(strings.NewReader(strings.Repeat("x", pad)+quoted+strings.Repeat("y", 9000)), redact.HeaderSecrets(http.Header{"X-Api-Key": {secret}}))
		if strings.Contains(got, "/") || strings.Contains(got, "S3cret") {
			t.Fatalf("a secret that starts after %d bytes leaked in part: %q", pad, got[len(got)-80:])
		}
	}
}

// A secret can contain another one. Cutting between them must not leave the
// outer one in part.
func TestReadErrorBodyWithNestedSecrets(t *testing.T) {
	const inner = "abcdefghijkl"
	const outer = "OUTERHEAD-" + inner + "-OUTERTAIL"
	for pad := diagnostic.Max - 80; pad < diagnostic.Max+80; pad++ {
		got := readErrorBody(strings.NewReader(strings.Repeat("x", pad)+outer+outer+strings.Repeat("y", 9000)), []string{inner, outer})
		if strings.Contains(got, "OUTER") || strings.Contains(got, "abcd") {
			t.Fatalf("after %d bytes: %q", pad, got[len(got)-80:])
		}
	}
}
