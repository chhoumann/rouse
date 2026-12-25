// Package diagnostic bounds the error text rouse keeps: of a failed delivery, a
// failed poll and an upstream's error answer.
package diagnostic

import (
	"strings"
	"unicode/utf8"
)

const (
	// Max is SQLite's page size. Every retry rewrites the row that holds the
	// error, which took 56us with an error of 500 bytes or 4 KiB, 132us with
	// 8 KiB and 725us with 64 KiB.
	Max = 4 << 10
	// Truncated marks where text was cut.
	Truncated = "... [truncated]"
)

// Truncate cuts the end of s so that it fits in Max, and says so. The result is
// valid UTF-8.
func Truncate(s string) string { return TruncateTo(strings.ToValidUTF8(s, "?"), Max) }

// TruncateTo cuts the end of s, which is valid UTF-8, to fit in limit bytes with
// the mark.
func TruncateTo(s string, limit int) string {
	if len(s) <= limit {
		return s
	}
	end := max(limit-len(Truncated), 0)
	for end > 0 && !utf8.RuneStart(s[end]) {
		end--
	}
	return s[:end] + Truncated
}
