// Package redact keeps credentials out of subjects, logs and stored errors.
package redact

import (
	"net/url"
	"regexp"
	"strings"
)

// URL is raw without the parts that carry credentials: user info, query and
// fragment. A dropped query reads "?redacted".
func URL(raw string) string {
	u, err := url.Parse(raw)
	if err != nil {
		return "<invalid url>"
	}
	u.User, u.Fragment, u.RawFragment = nil, "", ""
	if u.RawQuery != "" || u.ForceQuery {
		u.RawQuery, u.ForceQuery = "redacted", false
	}
	return u.String()
}

// URLSecrets are the forms in which a server can quote the credentials of
// the URL raw it was sent: its query, raw and decoded, and its user info.
func URLSecrets(raw string) []string {
	u, err := url.Parse(raw)
	if err != nil {
		return []string{raw}
	}
	decoded, _ := url.QueryUnescape(u.RawQuery)
	password, _ := u.User.Password()
	return []string{u.RawQuery, decoded, u.User.String(), password}
}

var urlPattern = regexp.MustCompile(`(?i)https?://[^\s"'<>]+`)

// Secrets redacts s, text quoted from elsewhere such as an error body. Each
// non-empty secret becomes "[redacted]", and every http(s) URL in s goes
// through URL, so a URL echoed in a form no secret matches still hides its
// credentials.
func Secrets(s string, secrets ...string) string {
	for _, secret := range secrets {
		if secret != "" {
			s = strings.ReplaceAll(s, secret, "[redacted]")
		}
	}
	return urlPattern.ReplaceAllStringFunc(s, URL)
}
