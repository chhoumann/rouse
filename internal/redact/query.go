package redact

import (
	"net/url"
	"slices"
	"strings"
	"unicode"
)

// sensitiveParts mark a parameter name wherever they stand in it: no ordinary
// word holds them.
var sensitiveParts = []string{
	"secret", "token", "password", "passwd", "passphrase", "signature", "credential", "bearer", "session", "apikey",
	"accesskey", "authorization",
}

// sensitiveEndings mark a parameter name when a word of it ends in them, as in
// x-auth, userPwd or subscriptionkey. Ordinary words hold them elsewhere, such as
// author and design.
var sensitiveEndings = []string{"auth", "jwt", "key", "keys", "pwd", "sig"}

// sensitiveWords mark a parameter name only as a whole word of it.
var sensitiveWords = []string{"code", "otp", "pass", "pw", "sid", "sign"}

// notSecretCodes are names whose word "code" says what happened or where.
var notSecretCodes = []string{"country", "currency", "error", "exit", "language", "postal", "status", "zip"}

// SensitiveParam reports whether a query parameter with this name carries a
// credential. The case and the way the name joins its words do not matter.
func SensitiveParam(name string) bool {
	lower := strings.ToLower(name)
	if slices.ContainsFunc(sensitiveParts, func(part string) bool { return strings.Contains(lower, part) }) {
		return true
	}
	// A capital may start a word, as in userPass, or mean nothing, as in kEy.
	return sensitiveWord(nameWords(name)) || sensitiveWord(nameWords(lower))
}

func sensitiveWord(words []string) bool {
	for i, word := range words {
		if word == "code" && i > 0 && slices.Contains(notSecretCodes, words[i-1]) {
			continue
		}
		if slices.Contains(sensitiveWords, word) || slices.ContainsFunc(sensitiveEndings, func(end string) bool { return strings.HasSuffix(word, end) }) {
			return true
		}
	}
	return false
}

// nameWords splits a name at punctuation and where camelCase starts a word.
func nameWords(name string) []string {
	var b strings.Builder
	prev := ' '
	for _, r := range name {
		switch {
		case !unicode.IsLetter(r) && !unicode.IsDigit(r):
			b.WriteByte(' ')
		case unicode.IsUpper(r) && unicode.IsLower(prev):
			b.WriteByte(' ')
			fallthrough
		default:
			b.WriteRune(unicode.ToLower(r))
		}
		prev = r
	}
	return strings.Fields(b.String())
}

// param is one parameter of a raw query, with the separator after it.
type param struct {
	raw, value, sep string
	secret          bool
}

// params splits a raw query. Some servers take ";" for a separator too, and
// "&amp;" ends in one. A parameter without a name to judge it by counts as a
// secret, and so does one whose value is a URL that carries one.
func params(query string) []param {
	var out []param
	for query != "" {
		p := param{raw: query}
		if i := strings.IndexAny(query, "&;"); i >= 0 {
			p.raw, p.sep, query = query[:i], query[i:i+1], query[i+1:]
		} else {
			query = ""
		}
		name, value, named := strings.Cut(p.raw, "=")
		p.value = value
		if !named {
			p.value = p.raw // Without a "=", all of it is the value.
		}
		decodedName, nameErr := url.QueryUnescape(name)
		named = named && strings.TrimSpace(decodedName) != ""
		decoded, valueErr := url.QueryUnescape(value)
		p.secret = p.value != "" && (!named || nameErr != nil || valueErr != nil || SensitiveParam(decodedName) || quotesSecretURL(decoded))
		out = append(out, p)
	}
	return out
}

func quotesSecretURL(value string) bool {
	return strings.Contains(value, "://") && urlPattern.ReplaceAllStringFunc(value, URL) != value
}

// redactQuery replaces the secrets in a raw query and leaves the rest readable.
func redactQuery(query string) string {
	var b strings.Builder
	for _, p := range params(query) {
		if p.secret {
			b.WriteString(strings.TrimSuffix(p.raw, p.value) + mark)
		} else {
			b.WriteString(p.raw)
		}
		b.WriteString(p.sep)
	}
	return b.String()
}
