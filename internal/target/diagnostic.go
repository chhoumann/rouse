package target

import (
	"io"
	"regexp"
	"strings"
	"unicode/utf8"

	"github.com/chhoumann/rouse/internal/diagnostic"
	"github.com/chhoumann/rouse/internal/redact"
)

// tailWriter keeps the last diagnostic.Max bytes written to it, so a chatty
// command cannot grow the daemon's memory. A command says last why it failed.
type tailWriter struct {
	buf     []byte
	dropped bool
}

func (w *tailWriter) Write(p []byte) (int, error) {
	w.buf = append(w.buf, p...)
	if over := len(w.buf) - diagnostic.Max; over > 0 {
		w.buf = append(w.buf[:0], w.buf[over:]...)
		w.dropped = true
	}
	return len(p), nil
}

// tail is the end of the output, in at most limit bytes with the marker.
func (w *tailWriter) tail(limit int) string {
	s := strings.TrimSpace(strings.ToValidUTF8(string(w.buf), "?"))
	if !w.dropped && len(s) <= limit {
		return s
	}
	start := max(len(s)-max(limit-len(diagnostic.Truncated), 0), 0)
	for start < len(s) && !utf8.RuneStart(s[start]) {
		start++
	}
	return diagnostic.Truncated + s[start:]
}

// readErrorBody reads the start of an error answer, without secrets. It reads
// far enough past diagnostic.Max that a secret which starts before it is seen
// whole, and drops what follows, where the end of the read may split one.
func readErrorBody(body io.Reader, secrets []string) string {
	longest := 0
	for _, s := range secrets {
		longest = max(longest, len(s))
	}
	longest *= redact.MaxQuoted
	limit := diagnostic.Max + longest
	data, err := io.ReadAll(io.LimitReader(body, int64(limit)+1))
	raw := string(data)
	if err == nil && len(raw) <= limit {
		return strings.TrimSpace(redact.Secrets(raw, secrets...))
	}
	raw = raw[:wholeSecrets(raw, max(len(raw)-longest, 0), secrets)]
	return strings.TrimSpace(redact.Secrets(raw, secrets...)) + diagnostic.Truncated
}

// openURL is a URL that runs up to the end of the text.
var openURL = regexp.MustCompile(`(?i)https?://[^\s"'<>]*$`)

// wholeSecrets moves the cut of raw at end back until it splits neither a secret
// nor a URL, whose credentials redaction finds only in the whole URL.
func wholeSecrets(raw string, end int, secrets []string) int {
	quoted := redact.Quoted(raw, secrets...)
	for {
		before := end
		for _, span := range quoted {
			if span[0] < end && end < span[1] {
				end = span[0]
			}
		}
		if loc := openURL.FindStringIndex(raw[:end]); loc != nil {
			end = loc[0]
		}
		if end == before {
			return end
		}
	}
}
