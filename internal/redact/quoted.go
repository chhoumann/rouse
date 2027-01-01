package redact

import (
	"cmp"
	"fmt"
	"slices"
	"strings"
	"unicode/utf16"
	"unicode/utf8"
)

// MaxQuoted is how many bytes each byte of a secret takes at most in a copy that
// Quoted finds: 6 as in \u002f, or 8 for one that is not UTF-8, as &#65533;.
const MaxQuoted = 8

// Quoted finds the copies of the secrets in s, as the start and end of each. A
// copy may be escaped for a URL, JSON or HTML, in whole or in part. At the same
// start the longest secret wins, so a shorter one never leaves the rest of it.
func Quoted(s string, secrets ...string) [][2]int {
	ordered := slices.DeleteFunc(slices.Clone(secrets), func(secret string) bool { return secret == "" })
	slices.SortFunc(ordered, func(a, b string) int {
		return cmp.Or(cmp.Compare(len(b), len(a)), cmp.Compare(a, b))
	})
	ordered = slices.Compact(ordered)
	spelled := make([][][]string, len(ordered))
	for i, secret := range ordered {
		spelled[i] = spellings(secret)
	}
	var spans [][2]int
	for start := 0; start < len(s); {
		end := start
		for _, chars := range spelled {
			if end = start + prefix(s[start:], chars); end > start {
				spans = append(spans, [2]int{start, end})
				break
			}
		}
		start = max(end, start+1)
	}
	return spans
}

// prefix is the length of the copy at the start of s of the secret whose
// characters are spelled in any of these ways, or 0 without one.
func prefix(s string, chars [][]string) int {
	// A "%" may stand for itself or start an escape, so follow each reading.
	ends := []int{0}
	for _, ways := range chars {
		var next []int
		for _, end := range ends {
			for _, way := range ways {
				if strings.HasPrefix(s[end:], way) {
					next = append(next, end+len(way))
				}
			}
		}
		if len(next) == 0 {
			return 0
		}
		slices.Sort(next)
		ends = slices.Compact(next)
	}
	return ends[len(ends)-1]
}

var entities = map[string]string{"&": "&amp;", "<": "&lt;", ">": "&gt;", `"`: "&quot;", "'": "&apos;"}

// spellings are the ways to write each character of secret. Encoders leave ASCII
// letters and digits alone.
func spellings(secret string) [][]string {
	var chars [][]string
	for secret != "" {
		r, size := utf8.DecodeRuneInString(secret)
		char := secret[:size]
		secret = secret[size:]
		ways := []string{char}
		if r >= utf8.RuneSelf || !isAlnum(byte(r)) {
			var percent, lower, upper string
			for _, b := range []byte(char) {
				percent += fmt.Sprintf("%%%02x", b)
			}
			for _, unit := range utf16.Encode([]rune{r}) {
				lower += fmt.Sprintf(`\u%04x`, unit)
				upper += fmt.Sprintf(`\u%04X`, unit)
			}
			ways = append(ways, percent, strings.ToUpper(percent), lower, upper,
				fmt.Sprintf("&#%d;", r), fmt.Sprintf("&#%03d;", r), fmt.Sprintf("&#x%x;", r), fmt.Sprintf("&#x%X;", r))
			if entity := entities[char]; entity != "" {
				ways = append(ways, entity)
			}
			switch char {
			case `"`, `\`, "/":
				ways = append(ways, `\`+char)
			case " ":
				ways = append(ways, "+")
			}
		}
		chars = append(chars, ways)
	}
	return chars
}

func isAlnum(b byte) bool {
	return '0' <= b && b <= '9' || 'a' <= b && b <= 'z' || 'A' <= b && b <= 'Z'
}
