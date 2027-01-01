// Package redact keeps credentials out of subjects, API responses, logs and stored errors.
package redact

import (
	"cmp"
	"encoding/base64"
	"net/http"
	"net/url"
	"regexp"
	"strings"
)

// mark stands where a secret was.
const mark = "[redacted]"

// pathUserInfo is the user info of a URL inside an escaped path, as in
// /proxy/http://user:pass@host/. That URL may be escaped once more.
var pathUserInfo = regexp.MustCompile(`(?i)((?::|%3a)(?:/|%2f){2})((?:[^%/]|%[^2]|%2[^f])*)(?:@|%40)`)

// URL is raw without the parts that carry credentials: user info, also of a URL
// in the path, fragment, and the values of query parameters that SensitiveParam
// names or that have no name.
func URL(raw string) string {
	u, ok := parse(raw)
	if !ok {
		return "<invalid url>"
	}
	u.RawQuery = redactQuery(u.RawQuery)
	if path := u.EscapedPath(); pathUserInfo.MatchString(path) {
		u.RawPath = pathUserInfo.ReplaceAllString(path, "$1")
		u.Path, _ = url.PathUnescape(u.RawPath)
	}
	return u.String()
}

// Endpoint is raw without its user info, query and fragment. A dropped query
// reads "?redacted". It names a subject, which must not change with the
// parameters that URL shows. Stored watches and events have it, so it keeps the
// path as it is, even with the user info of a URL in it.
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

// URLSecrets are the credentials of the URL raw that the server it was sent to
// can quote: the secret values of its query, and the user info of the URL and of
// those in its path. Values on their own catch a server that quotes the query in
// another order.
func URLSecrets(raw string) []string {
	u, err := url.Parse(raw)
	if err != nil {
		return []string{raw}
	}
	var secrets []string
	for _, p := range params(u.RawQuery) {
		if p.secret {
			decoded, _ := url.QueryUnescape(p.value)
			secrets = append(secrets, p.value, decoded)
		}
	}
	for _, m := range pathUserInfo.FindAllStringSubmatch(u.EscapedPath(), -1) {
		info, _ := url.PathUnescape(m[2])
		secrets = append(secrets, userInfoSecrets(info)...)
	}
	if u.User != nil {
		password, _ := u.User.Password()
		secrets = append(secrets, userInfoSecrets(u.User.Username()+":"+password)...)
	}
	return secrets
}

// userInfoSecrets are the secrets in "user:password": both, the password, and the
// Basic credential they are sent as. A user without a password is a token.
func userInfoSecrets(info string) []string {
	user, password, _ := strings.Cut(info, ":")
	if user == "" && password == "" {
		return nil
	}
	both := user + ":" + password
	return []string{both, cmp.Or(password, user), base64.StdEncoding.EncodeToString([]byte(both))}
}

var urlPattern = regexp.MustCompile(`(?i)https?://[^\s"'<>]+`)

var protocolHeaders = map[string]bool{
	"Accept":               true,
	"Content-Type":         true,
	"User-Agent":           true,
	"X-Github-Api-Version": true,
}

// HeaderSecrets returns every non-protocol request header value, plus the
// credential after an auth scheme such as "Bearer ", and what a Basic one encodes.
func HeaderSecrets(h http.Header) []string {
	var secrets []string
	for name, vs := range h {
		if protocolHeaders[http.CanonicalHeaderKey(name)] {
			continue
		}
		for _, v := range vs {
			scheme, credential, _ := strings.Cut(v, " ")
			secrets = append(secrets, v, credential)
			if info, err := base64.StdEncoding.DecodeString(credential); err == nil && strings.EqualFold(scheme, "Basic") {
				secrets = append(secrets, userInfoSecrets(string(info))...)
			}
		}
	}
	return secrets
}

// Secrets redacts s, text quoted from elsewhere such as an error body. Each copy
// of a secret that Quoted finds becomes the mark, and every http(s) URL in s goes
// through URL, so a URL echoed in a form no secret matches still hides its
// credentials.
func Secrets(s string, secrets ...string) string {
	var b strings.Builder
	end := 0
	for _, span := range Quoted(s, secrets...) {
		b.WriteString(s[end:span[0]] + mark)
		end = span[1]
	}
	b.WriteString(s[end:])
	return urlPattern.ReplaceAllStringFunc(b.String(), URL)
}
