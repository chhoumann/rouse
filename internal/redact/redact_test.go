package redact

import (
	"net/http"
	"strings"
	"testing"
)

func TestURLRedactsCredentials(t *testing.T) {
	cases := map[string]string{
		"https://user:pass@example.com/hook?key=secret&a=1#frag": "https://example.com/hook?redacted",
		"https://user@example.com/hook":                          "https://example.com/hook",
		"https://:pass@example.com/hook":                         "https://example.com/hook",
		"https://user:p@ss@example.com/hook?sig=secret&flag":     "https://example.com/hook?redacted",
		"https://example.com/hook?flag":                          "https://example.com/hook?redacted",
		"https://example.com/hook?":                              "https://example.com/hook?redacted",
		"https://example.com/hook#secret":                        "https://example.com/hook",
		"https://example.com/hook":                               "https://example.com/hook",
		"://bad":                                                 "<invalid url>",
		"http://user:pass@bad host/path?k=v":                     "<invalid url>",
		"https:user:pass@example.com/hook?k=v":                   "<invalid url>",
		"user:pass@example.com/hook":                             "<invalid url>",
	}
	for in, want := range cases {
		if got := URL(in); got != want {
			t.Errorf("URL(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestSecretsRedactsLongestFirstWithoutSubstringLeak(t *testing.T) {
	// Short secret passed before a longer secret that contains it must not
	// break matching of the longer secret and leave the suffix exposed.
	got := Secrets("failed with tok-long-secret and tok", "tok", "tok-long-secret")
	if strings.Contains(got, "long-secret") || strings.Contains(got, "tok") {
		t.Fatalf("Secrets leaked suffix or token: %q", got)
	}
	if want := "failed with [redacted] and [redacted]"; got != want {
		t.Fatalf("Secrets = %q, want %q", got, want)
	}

	// A secret that is a substring of "[redacted]" must not corrupt prior replacements.
	got = Secrets("got secret-value and red", "red", "secret-value")
	if want := "got [redacted] and [redacted]"; got != want {
		t.Fatalf("Secrets corrupted replacement: %q, want %q", got, want)
	}
}

func TestURLSecretsHandlesUserinfoQueryAndBareFlags(t *testing.T) {
	raw := "https://alice:p@ss@example.com/x?token&sig=s1gned&a=b"
	secrets := URLSecrets(raw)
	body := "denied user p@ss for token and sig=s1gned at https://alice:p@ss@example.com/x?sig=s1gned"
	got := Secrets(body, secrets...)
	for _, leak := range []string{"p@ss", "token", "s1gned"} {
		if strings.Contains(got, leak) {
			t.Errorf("Secrets(%q) leaked %q -> %q", body, leak, got)
		}
	}
}

func TestHeaderSecretsExcludesProtocolHeaders(t *testing.T) {
	h := http.Header{
		"Accept":               {"application/json"},
		"Content-Type":         {"application/json"},
		"User-Agent":           {"rouse"},
		"X-Github-Api-Version": {"2022-11-28"},
		"Authorization":        {"Bearer t0k-secret"},
		"X-Api-Key":            {"k3y-val"},
	}
	secrets := HeaderSecrets(h)
	body := "Accept application/json Content-Type application/json User-Agent rouse 2022-11-28 auth t0k-secret key k3y-val"
	got := Secrets(body, secrets...)
	for _, leak := range []string{"t0k-secret", "k3y-val"} {
		if strings.Contains(got, leak) {
			t.Errorf("HeaderSecrets leaked %q in %q", leak, got)
		}
	}
	for _, keep := range []string{"application/json", "rouse", "2022-11-28"} {
		if !strings.Contains(got, keep) {
			t.Errorf("HeaderSecrets over-redacted protocol header value %q in %q", keep, got)
		}
	}
}
