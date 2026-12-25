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

// mark stands where a secret was.
const mark = "[redacted]"

// URL is raw without the parts that carry credentials: user info, fragment, and
// the values of query parameters that SensitiveParam names or that have no name.
func URL(raw string) string {
	u, ok := parse(raw)
	if !ok {
		return "<invalid url>"
	}
	u.RawQuery = redactQuery(u.RawQuery)
	return u.String()
}

// Endpoint is raw without its user info, query and fragment. A dropped query
// reads "?redacted". It names a subject, which must not change with the
// parameters that URL shows.
func Endpoint(raw string) string {
	u, ok := parse(raw)
	if !ok {
		return "<invalid url>"
	}
	if u.RawQuery != "" || u.ForceQuery {
		u.RawQuery, u.ForceQuery = "redacted", false
	}
	return u.String()
}

func parse(raw string) (*url.URL, bool) {
	u, err := url.Parse(raw)
	if err != nil || u.Opaque != "" {
		return nil, false
	}
	u.User, u.Fragment, u.RawFragment = nil, "", ""
	return u, true
}

// URLSecrets are the forms in which a server can quote the credentials of
// the URL raw it was sent: the secret values of its query, raw, decoded and
// escaped for HTML, and its user info, also as the Basic credential it is sent
// as. Values on their own catch a server that quotes the query in another order.
func URLSecrets(raw string) []string {
	u, err := url.Parse(raw)
	if err != nil {
		return []string{raw}
	}
	var secrets []string
	for _, p := range params(u.RawQuery) {
		if p.secret {
			decoded, _ := url.QueryUnescape(p.value)
			secrets = append(secrets, p.value, decoded, html.EscapeString(p.value), html.EscapeString(decoded))
		}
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
// non-empty secret becomes the mark, longest first so a shorter secret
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
			pairs = append(pairs, secret, mark)
		}
		s = strings.NewReplacer(pairs...).Replace(s)
	}
	return urlPattern.ReplaceAllStringFunc(s, URL)
}
