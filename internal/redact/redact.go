// Package redact keeps credentials out of subjects, API responses, logs and stored errors.
package redact

import (
	"cmp"
	"encoding/base64"
	"html"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strings"
)

// URL is raw without the parts that carry credentials: user info, query and
// fragment. A dropped query reads "?redacted".
func URL(raw string) string {
	u, err := url.Parse(raw)
	if err != nil || u.Opaque != "" {
		return "<invalid url>"
	}
	u.User, u.Fragment, u.RawFragment = nil, "", ""
	if u.RawQuery != "" || u.ForceQuery {
		u.RawQuery, u.ForceQuery = "redacted", false
	}
	return u.String()
}

// minSecret is the shortest query value redacted on its own: NIST SP 800-63B's
// minimum password length. A shorter one, such as page=1, is no credential, and
// redacting it would garble the error around it.
const minSecret = 8

// URLSecrets are the forms in which a server can quote the credentials of
// the URL raw it was sent: its query, each of its parameters and their values,
// raw, decoded and escaped for HTML, and its user info, also as the Basic
// credential it is sent as. A parameter on its own catches a server that quotes
// the query in an order or form no whole query matches, such as a relative link
// with "&" written as "&amp;".
func URLSecrets(raw string) []string {
	u, err := url.Parse(raw)
	if err != nil {
		return []string{raw}
	}
	parts := []string{u.RawQuery}
	for param := range strings.SplitSeq(u.RawQuery, "&") {
		parts = append(parts, param)
		if _, value, _ := strings.Cut(param, "="); len(value) >= minSecret {
			parts = append(parts, value)
		}
	}
	var secrets []string
	for _, q := range parts {
		decoded, _ := url.QueryUnescape(q)
		secrets = append(secrets, q, decoded, html.EscapeString(q), html.EscapeString(decoded))
	}
	if u.User == nil {
		return secrets
	}
	password, _ := u.User.Password()
	basic := base64.StdEncoding.EncodeToString([]byte(u.User.Username() + ":" + password))
	return append(secrets, u.User.String(), password, basic)
}

var urlPattern = regexp.MustCompile(`(?i)https?://[^\s"'<>]+`)

var protocolHeaders = map[string]bool{
	"Accept":               true,
	"Content-Type":         true,
	"User-Agent":           true,
	"X-Github-Api-Version": true,
}

// HeaderSecrets returns every non-protocol request header value, plus the
// credential after an auth scheme such as "Bearer ".
func HeaderSecrets(h http.Header) []string {
	var secrets []string
	for name, vs := range h {
		if protocolHeaders[http.CanonicalHeaderKey(name)] {
			continue
		}
		for _, v := range vs {
			_, credential, _ := strings.Cut(v, " ")
			secrets = append(secrets, v, credential)
		}
	}
	return secrets
}

// Secrets redacts s, text quoted from elsewhere such as an error body. Each
// non-empty secret becomes "[redacted]", longest first so a shorter secret
// never breaks matching of a longer one, and every http(s) URL in s goes
// through URL, so a URL echoed in a form no secret matches still hides its
// credentials.
func Secrets(s string, secrets ...string) string {
	ordered := make([]string, 0, len(secrets))
	for _, secret := range secrets {
		if secret != "" {
			ordered = append(ordered, secret)
		}
	}
	slices.SortFunc(ordered, func(a, b string) int {
		return cmp.Or(cmp.Compare(len(b), len(a)), cmp.Compare(a, b))
	})
	ordered = slices.Compact(ordered)
	if len(ordered) > 0 {
		pairs := make([]string, 0, 2*len(ordered))
		for _, secret := range ordered {
			pairs = append(pairs, secret, "[redacted]")
		}
		s = strings.NewReplacer(pairs...).Replace(s)
	}
	return urlPattern.ReplaceAllStringFunc(s, URL)
}
