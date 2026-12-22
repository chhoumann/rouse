package transition

import (
	"cmp"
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
			parts = append(parts, name+" changed"+changeHints(before, after))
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
	line = OneLine(line)
	if len(line) > maxSummary {
		line = strings.ToValidUTF8(line[:maxSummary], "") + "..."
	}
	return line
}

// maxSummary keeps a summary deliverable: Linux refuses to run a command with
// an argument or environment string over 128 KiB. Half of that leaves room for
// the text a target's template puts around it. The full values ride in the
// wake's state and before.
const maxSummary = 64 << 10

// OneLine escapes control characters, such as a newline in a map key, as Go
// writes them in a string literal, so text from elsewhere stays one line and
// cannot drive a terminal.
func OneLine(s string) string {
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

// changeHints summarizes map or numbered-list changes so the summary line
// names the affected items without requiring callers to inspect full state.
func changeHints(before, after any) string {
	if h := keyHints(before, after); h != "" {
		return h
	}
	return listHints(before, after)
}

// keyHints names the keys a map change added (+), removed (-) or changed
// (~), in key order, as " (+#45, ~#12)".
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

type itemHint struct {
	number int64
	author string
}

// listHints names the target issue/PR numbers and authors of added or updated
// items in a list of numbered, authored objects (such as github.repo comments),
// formatted as " (#2351 by alice, #2352 by bot[bot])". Duplicate (number,
// author) pairs are collapsed so a burst on one target does not hide another.
// When no items were added or updated (only removed), it names removed items
// with a "-" prefix so sliding-window evictions during additions are never
// misreported as deletions.
func listHints(before, after any) string {
	b, bok := before.([]any)
	a, aok := after.([]any)
	if (!bok && before != nil) || (!aok && after != nil) {
		return ""
	}
	beforeByID := indexItems(b)
	var changed []itemHint
	sawAddedOrUpdated := false
	for _, raw := range a {
		m, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		key, ok := itemKey(m)
		if !ok {
			continue
		}
		if prev, exists := beforeByID[key]; exists && sameValue(m, prev) {
			continue
		}
		sawAddedOrUpdated = true
		if h, ok := extractItemHint(m); ok {
			changed = append(changed, h)
		}
	}
	prefix := ""
	if !sawAddedOrUpdated {
		afterByID := indexItems(a)
		for _, raw := range b {
			m, ok := raw.(map[string]any)
			if !ok {
				continue
			}
			key, ok := itemKey(m)
			if !ok {
				continue
			}
			if _, exists := afterByID[key]; exists {
				continue
			}
			if h, ok := extractItemHint(m); ok {
				changed = append(changed, h)
			}
		}
		prefix = "-"
	}
	if len(changed) == 0 {
		return ""
	}
	slices.SortFunc(changed, func(x, y itemHint) int {
		return cmp.Or(cmp.Compare(x.number, y.number), strings.Compare(x.author, y.author))
	})
	changed = slices.Compact(changed)

	shown := min(len(changed), maxKeyHints)
	hints := make([]string, 0, shown+1)
	for _, h := range changed[:shown] {
		s := fmt.Sprintf("%s#%d", prefix, h.number)
		if h.author != "" {
			s += " by " + h.author
		}
		hints = append(hints, s)
	}
	if extra := len(changed) - maxKeyHints; extra > 0 {
		hints = append(hints, fmt.Sprintf("+%d more", extra))
	}
	return " (" + strings.Join(hints, ", ") + ")"
}

func indexItems(list []any) map[string]map[string]any {
	if len(list) == 0 {
		return nil
	}
	byID := make(map[string]map[string]any, len(list))
	for _, raw := range list {
		m, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		if key, ok := itemKey(m); ok {
			byID[key] = m
		}
	}
	return byID
}

func itemKey(m map[string]any) (string, bool) {
	id, ok := m["id"]
	if !ok || id == nil {
		return "", false
	}
	idStr := String(id)
	if idStr == "" {
		return "", false
	}
	if kind := String(m["kind"]); kind != "" {
		return kind + ":" + idStr, true
	}
	return idStr, true
}

func extractItemHint(m map[string]any) (itemHint, bool) {
	authorVal, hasAuthor := m["author"]
	if !hasAuthor {
		return itemHint{}, false
	}
	var author string
	if authorVal != nil {
		s, ok := authorVal.(string)
		if !ok {
			return itemHint{}, false
		}
		author = s
	}
	numVal, hasNum := m["number"]
	if !hasNum || numVal == nil {
		return itemHint{}, false
	}
	n, err := strconv.ParseInt(String(numVal), 10, 64)
	if err != nil || n <= 0 {
		return itemHint{}, false
	}
	return itemHint{number: n, author: author}, true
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
