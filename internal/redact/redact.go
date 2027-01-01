// Package redact keeps credentials out of subjects, API responses, logs and stored errors.
package redact

import (
	"bytes"
	"cmp"
	"encoding/base64"
	"encoding/json"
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
// the URL raw it was sent: the secret values of its query, raw and decoded, and
// its user info, also as the Basic credential it is sent as. Values on their own
// catch a server that quotes the query in another order.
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
	if u.User != nil {
		password, _ := u.User.Password()
		if info := userInfoSecrets(u.User.Username(), password); info != nil {
			secrets = append(append(secrets, info...), u.User.String())
		}
	}
	return escaped(secrets)
}

// userInfoSecrets are both together, the password, and the Basic credential they
// are sent as. A user without a password is a token.
func userInfoSecrets(user, password string) []string {
	if user == "" && password == "" {
		return nil
	}
	both := user + ":" + password
	return []string{both, cmp.Or(password, user), base64.StdEncoding.EncodeToString([]byte(both))}
}

var percentEscape = regexp.MustCompile(`%[0-9A-F]{2}`)

// escaped adds to secrets each of them as a server writes it into JSON, a URL or HTML.
func escaped(secrets []string) []string {
	out := slices.Clone(secrets)
	for _, secret := range secrets {
		var b bytes.Buffer
		enc := json.NewEncoder(&b)
		enc.SetEscapeHTML(false)
		enc.Encode(secret)
		inJSON := strings.Trim(b.String(), "\n")
		inJSON = inJSON[1 : len(inJSON)-1]
		// The last three are as Go, Gson and .NET write it.
		out = append(out, inJSON, strings.ReplaceAll(inJSON, "/", `\/`),
			strings.NewReplacer("&", `\u0026`, "<", `\u003c`, ">", `\u003e`).Replace(inJSON),
			strings.NewReplacer("&", `\u0026`, "<", `\u003c`, ">", `\u003e`, "=", `\u003d`, "'", `\u0027`).Replace(inJSON),
			strings.NewReplacer(`\\`, `\\`, `\"`, `\u0022`, "&", `\u0026`, "<", `\u003C`, ">", `\u003E`, "+", `\u002B`, "'", `\u0027`, "`", `\u0060`).Replace(inJSON))

		query := url.QueryEscape(secret)
		path := strings.ReplaceAll(query, "+", "%20")
		for _, percent := range []string{query, path, strings.ReplaceAll(path, "%2F", "/"), url.PathEscape(secret)} {
			out = append(out, percent, percentEscape.ReplaceAllStringFunc(percent, strings.ToLower))
		}

		// Go, PHP and Python write quotes each in their own way.
		page := html.EscapeString(secret)
		out = append(out, page, strings.NewReplacer("&#34;", "&quot;", "&#39;", "&#039;").Replace(page),
			strings.NewReplacer("&#34;", "&quot;", "&#39;", "&#x27;").Replace(page))
	}
	return out
}

var urlPattern = regexp.MustCompile(`(?i)https?://[^\s"'<>]+`)

var protocolHeaders = map[string]bool{
	"Accept":               true,
	"Content-Type":         true,
	"User-Agent":           true,
	"X-Github-Api-Version": true,
}

// HeaderSecrets are the forms in which a server can quote every non-protocol
// request header value, the credential after an auth scheme such as "Bearer ",
// and the user info in a Basic one.
func HeaderSecrets(h http.Header) []string {
	var secrets []string
	for name, vs := range h {
		if protocolHeaders[http.CanonicalHeaderKey(name)] {
			continue
		}
		for _, v := range vs {
			scheme, credential, _ := strings.Cut(v, " ")
			secrets = append(secrets, v, credential)
			if info, err := base64.RawStdEncoding.DecodeString(strings.TrimRight(credential, "=")); err == nil && strings.EqualFold(scheme, "Basic") {
				user, password, _ := strings.Cut(string(info), ":")
				secrets = append(secrets, userInfoSecrets(user, password)...)
			}
		}
	}
	return escaped(secrets)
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
