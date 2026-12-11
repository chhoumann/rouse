package transition

import (
	"fmt"
	"strings"
)

// Summary renders a transition as one line, such as
// "acme/app#7: checks_state pending -> failure, comments changed".
func Summary(subject string, t Transition) string {
	var parts []string
	for _, name := range t.Changed {
		before, after := t.Before[name], t.State[name]
		if isScalar(before) && isScalar(after) {
			parts = append(parts, fmt.Sprintf("%s %s -> %s", name, display(before), display(after)))
		} else {
			parts = append(parts, name+" changed")
		}
	}
	line := subject + ": "
	switch t.Kind {
	case Initial:
		line += "first observation"
	default:
		line += strings.Join(parts, ", ")
	}
	if t.Kind == Noisy {
		line += fmt.Sprintf(" (noisy wake %d)", t.NoisyWakes)
	}
	if t.Completed {
		line += " (completed)"
	}
	return line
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
