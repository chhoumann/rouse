package transition

import (
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"unicode"
)

// Summary renders a transition as one line, such as
// "acme/app#7: checks changed (~test), checks_state pending -> failure".
func Summary(subject string, t Transition) string {
	var parts []string
	for _, name := range t.Changed {
		before, after := t.Before[name], t.State[name]
		if isScalar(before) && isScalar(after) {
			parts = append(parts, fmt.Sprintf("%s %s -> %s", name, display(before), display(after)))
		} else {
			parts = append(parts, name+" changed"+keyHints(before, after))
		}
	}
	line := subject + ": "
	switch t.Kind {
	case Initial:
		line += "first observation"
	case Error:
		line += "poll error: " + t.Error
	case Expired:
		line += "watch expired"
	default:
		line += strings.Join(parts, ", ")
	}
	if t.Kind == Noisy {
		line += fmt.Sprintf(" (noisy wake %d)", t.NoisyWakes)
	}
	if t.Completed {
		line += " (completed)"
	}
	return oneLine(line)
}

// oneLine escapes control characters, such as a newline in a map key, as Go
// writes them in a string literal, so a summary stays one line.
func oneLine(s string) string {
	var b strings.Builder
	for _, r := range s {
		if unicode.IsControl(r) {
			q := strconv.QuoteRune(r)
			b.WriteString(q[1 : len(q)-1])
		} else {
			b.WriteRune(r)
		}
	}
	return b.String()
}

// maxKeyHints keeps a summary one line. The full maps ride in the wake's
// state and before.
const maxKeyHints = 4

// keyHints names the keys a map change added (+), removed (-) or changed
// (~), in key order, as " (+#45, ~#12)". A list change has no keys to name.
func keyHints(before, after any) string {
	b, bok := before.(map[string]any)
	a, aok := after.(map[string]any)
	if (!bok && before != nil) || (!aok && after != nil) {
		return ""
	}
	keys := slices.Concat(slices.Collect(maps.Keys(a)), slices.Collect(maps.Keys(b)))
	slices.Sort(keys)
	var hints []string
	for _, k := range slices.Compact(keys) {
		bv, inB := b[k]
		av, inA := a[k]
		switch {
		case !inB:
			hints = append(hints, "+"+k)
		case !inA:
			hints = append(hints, "-"+k)
		case !sameValue(av, bv):
			hints = append(hints, "~"+k)
		}
	}
	if len(hints) == 0 {
		return ""
	}
	if extra := len(hints) - maxKeyHints; extra > 0 {
		hints = append(hints[:maxKeyHints], fmt.Sprintf("%d more", extra))
	}
	return " (" + strings.Join(hints, ", ") + ")"
}

// sameValue compares two values the fingerprint already encoded.
func sameValue(a, b any) bool {
	ak, _ := valueKey(a)
	bk, _ := valueKey(b)
	return string(ak) == string(bk)
}

func isScalar(v any) bool {
	switch v.(type) {
	case map[string]any, []any:
		return false
	}
	return true
}

func display(v any) string {
	if v == nil {
		return "none"
	}
	return String(v)
}
