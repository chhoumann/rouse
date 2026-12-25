package redact

import (
	"net/http"
	"strings"
	"testing"
)

func TestURLRedactsCredentials(t *testing.T) {
	cases := map[string]string{
		"https://user:pass@example.com/hook?key=secret&a=1#frag": "https://example.com/hook?key=[redacted]&a=1",
		"https://user@example.com/hook":                          "https://example.com/hook",
		"https://:pass@example.com/hook":                         "https://example.com/hook",
		"https://user:p@ss@example.com/hook?sig=secret&flag":     "https://example.com/hook?sig=[redacted]&[redacted]",
		"https://example.com/hook?flag":                          "https://example.com/hook?[redacted]",
		"https://example.com/hook?":                              "https://example.com/hook?",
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

func TestURLKeepsHarmlessParameters(t *testing.T) {
	for in, want := range map[string]string{
		"q=some-long-search-query&page=2":                       "q=some-long-search-query&page=2",
		"author=alice-in-chains&design=landing-page&keyword=xy": "author=alice-in-chains&design=landing-page&keyword=xy",
		"status_code=404&country_code=dk":                       "status_code=404&country_code=dk",
		"page=2&token=x":                                        "page=2&token=[redacted]",
		"TOKEN=x&Api_Key=1&apiKey=2":                            "TOKEN=[redacted]&Api_Key=[redacted]&apiKey=[redacted]",
		"to%6Ben=x&auth[pw]=y":                                  "to%6Ben=[redacted]&auth[pw]=[redacted]",
		"a=1;token=x":                                           "a=1;token=[redacted]",
		"a=1&amp;token=x":                                       "a=1&[redacted];token=[redacted]",
		"token=":                                                "token=",
		"next=https%3A%2F%2Fh%2F%3Fsig%3Dx&n=1":                 "next=[redacted]&n=1",
		"next=https%3A%2F%2Fh%2F%3Fq%3Dx":                       "next=https%3A%2F%2Fh%2F%3Fq%3Dx",
		"AuTh=ab&kEy=cd&%73Ig=ef&CoDe=gh&page=2":                "AuTh=[redacted]&kEy=[redacted]&%73Ig=[redacted]&CoDe=[redacted]&page=2",
		"=jk&q=1":                                               "=[redacted]&q=1",
		"%20=jk":                                                "%20=[redacted]",
		"Status_CoDe=404":                                       "Status_CoDe=404",
		"a%zz=1":                                                "a%zz=[redacted]",
	} {
		got := URL("https://h/p?" + in)
		if got != "https://h/p?"+want {
			t.Errorf("URL(?%s) = %s, want ?%s", in, got, want)
		}
		if again := URL(got); again != got {
			t.Errorf("URL(%s) = %s: redacting twice changes it", got, again)
		}
	}
	if got := Endpoint("https://u:p@h/p?q=1#f"); got != "https://h/p?redacted" {
		t.Errorf("Endpoint = %q", got)
	}
}

func TestSensitiveParam(t *testing.T) {
	for _, name := range []string{
		"token", "key", "secret", "auth", "password", "passwd", "pwd", "sig", "signature", "apikey", "api_key", "access_token",
		"refresh_token", "id_token", "client_secret", "private_token", "session", "jwt", "bearer", "credential", "X-Amz-Signature",
		"X-Amz-Credential", "X-Amz-Security-Token", "code", "x-auth", "userPwd", "subscriptionkey", "GoogleAccessId_sig", "SESSIONID",
		"AuTh", "kEy", "sIg", "CoDe", "PwD", "oTp", "x-aUTh", "ApI-kEY",
	} {
		if !SensitiveParam(name) {
			t.Errorf("%s is not redacted", name)
		}
	}
	for _, name := range []string{"q", "page", "limit", "author", "design", "keyword", "status_code", "errorCode", "assignee", "signal", "", "STATUS_CODE", "Status_CoDe", "statusCode"} {
		if SensitiveParam(name) {
			t.Errorf("%s is redacted", name)
		}
	}
}

// How long a value is says nothing about whether it is a secret.
func TestURLSecretsGoByName(t *testing.T) {
	secrets := URLSecrets("https://h/p?q=some-long-search-query&page=2&pwd=ab%2Bc")
	got := Secrets("no page 2 for some-long-search-query with pwd ab+c or ab%2Bc", secrets...)
	if want := "no page 2 for some-long-search-query with pwd [redacted] or [redacted]"; got != want {
		t.Errorf("got  %q\nwant %q", got, want)
	}
}

// A server may quote the values of any spelling, also in a URL of its own.
func TestURLSecretsOfAnySpelling(t *testing.T) {
	raw := "https://h/p?AuTh=s1&kEy=s2&%73Ig=s3&CoDe=s4&=s5&q=plain"
	got := Secrets("bad s1 s2 s3 s4 s5 for plain at "+raw, URLSecrets(raw)...)
	for _, secret := range []string{"s1", "s2", "s3", "s4", "s5"} {
		if strings.Contains(got, secret) {
			t.Errorf("%s leaked: %s", secret, got)
		}
	}
	if strings.Count(got, "plain") != 2 {
		t.Errorf("a harmless value was redacted: %s", got)
	}
}
