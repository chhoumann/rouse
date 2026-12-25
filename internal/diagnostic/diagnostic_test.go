package diagnostic

import (
	"strings"
	"testing"
	"unicode/utf8"
)

func TestTruncate(t *testing.T) {
	t.Parallel()
	for _, s := range []string{"", "short", strings.Repeat("x", Max)} {
		if got := Truncate(s); got != s {
			t.Errorf("Truncate changed %d bytes that fit", len(s))
		}
	}
	// Each padding puts the cut at another byte of a 3-byte rune.
	for pad := range 3 {
		got := Truncate(strings.Repeat("a", pad) + strings.Repeat("€", Max))
		if len(got) > Max || len(got) < Max-utf8.UTFMax || !utf8.ValidString(got) || !strings.HasSuffix(got, "€"+Truncated) {
			t.Errorf("pad %d: %d bytes ending in %q", pad, len(got), got[len(got)-24:])
		}
		if Truncate(got) != got {
			t.Errorf("pad %d: truncating twice cuts more", pad)
		}
	}
	if got := Truncate("a\xffb"); got != "a?b" {
		t.Errorf("invalid UTF-8 became %q", got)
	}
}
