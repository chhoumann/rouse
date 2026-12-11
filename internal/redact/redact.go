// Package redact keeps credentials out of subjects, logs and stored errors.
package redact

import (
	"net/url"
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

// Secrets replaces each non-empty secret in s with "[redacted]".
func Secrets(s string, secrets ...string) string {
	for _, secret := range secrets {
		if secret != "" {
			s = strings.ReplaceAll(s, secret, "[redacted]")
		}
	}
	return s
}
