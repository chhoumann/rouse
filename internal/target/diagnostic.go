package target

import (
	"io"
	"regexp"
	"strings"
	"unicode/utf8"

	"github.com/chhoumann/rouse/internal/redact"
)

const (
	// MaxDiagnostic bounds the error kept for a failed delivery, and so what is
	// captured of a command's output or a webhook's answer. It is SQLite's page
	// size. Every retry rewrites the outbox row, which took 56us with an error of
	// 500 bytes or 4 KiB, 132us with 8 KiB and 725us with 64 KiB.
	MaxDiagnostic = 4 << 10
	truncated     = "... [truncated]"
)

// Truncate cuts the end of s so that it fits in MaxDiagnostic, and says so.
func Truncate(s string) string {
	return truncateTo(strings.ToValidUTF8(s, "?"), MaxDiagnostic)
}

// truncateTo cuts the end of s, which is valid UTF-8, to fit in limit bytes with
// the marker.
func truncateTo(s string, limit int) string {
	if len(s) <= limit {
		return s
	}
	end := limit - len(truncated)
	for end > 0 && !utf8.RuneStart(s[end]) {
		end--
	}
	return s[:end] + truncated
}

// tailWriter keeps the last MaxDiagnostic bytes written to it, so a chatty
// command cannot grow the daemon's memory. A command says last why it failed.
type tailWriter struct {
	buf     []byte
	dropped bool
}

func (w *tailWriter) Write(p []byte) (int, error) {
	w.buf = append(w.buf, p...)
	if over := len(w.buf) - MaxDiagnostic; over > 0 {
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
	start := max(len(s)-max(limit-len(truncated), 0), 0)
	for start < len(s) && !utf8.RuneStart(s[start]) {
		start++
	}
	return truncated + s[start:]
}

// readErrorBody reads the start of an error answer, without secrets. It reads
// far enough past MaxDiagnostic that a secret which starts before it is seen
// whole, and drops what follows, where the end of the read may split one.
func readErrorBody(body io.Reader, secrets []string) string {
	longest := 0
	for _, s := range secrets {
		longest = max(longest, len(s))
	}
	limit := MaxDiagnostic + longest
	data, err := io.ReadAll(io.LimitReader(body, int64(limit)+1))
	raw := string(data)
	if err == nil && len(raw) <= limit {
		return strings.TrimSpace(redact.Secrets(raw, secrets...))
	}
	raw = raw[:wholeSecrets(raw, max(len(raw)-longest, 0), secrets)]
	return strings.TrimSpace(redact.Secrets(raw, secrets...)) + truncated
}

// openURL is a URL that runs up to the end of the text.
var openURL = regexp.MustCompile(`(?i)https?://[^\s"'<>]*$`)

// wholeSecrets moves the cut of raw at end back until it splits neither a secret
// nor a URL, whose credentials redaction finds only in the whole URL.
func wholeSecrets(raw string, end int, secrets []string) int {
	for {
		before := end
		for _, s := range secrets {
			// The only place for a copy of s with end inside it.
			from, to := max(end-len(s)+1, 0), min(end+len(s)-1, len(raw))
			if from < to {
				if i := strings.Index(raw[from:to], s); s != "" && i >= 0 {
					end = from + i
				}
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
