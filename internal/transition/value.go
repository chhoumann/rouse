package transition

import (
	"bytes"
	"encoding/json"
	"fmt"
	"maps"
	"math"
	"regexp"
	"slices"
	"strconv"
	"strings"
)

// Canonical encodes v as canonical JSON: object keys sorted, no HTML
// escaping, no trailing newline. Numbers keep their spelling.
func Canonical(v any) ([]byte, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return nil, err
	}
	return bytes.TrimSuffix(buf.Bytes(), []byte("\n")), nil
}

// valueKey is the canonical JSON of v with every number spelled by value, so
// equal values have equal keys.
func valueKey(v any) ([]byte, error) {
	return Canonical(byValue(v))
}

// byValue keeps a nil list or map nil, so it encodes as the null the store
// writes for it.
func byValue(v any) any {
	switch x := v.(type) {
	case json.Number:
		return json.Number(normalNumber(string(x)))
	case Observation:
		return byValue(map[string]any(x))
	case map[string]any:
		if x == nil {
			return x
		}
		out := make(map[string]any, len(x))
		for k, e := range x {
			out[k] = byValue(e)
		}
		return out
	case []any:
		if x == nil {
			return x
		}
		out := make([]any, len(x))
		for i, e := range x {
			out[i] = byValue(e)
		}
		return out
	}
	return v
}

// normalNumber spells a JSON number exactly, the way encoding/json spells a
// float64: no exponent unless the magnitude is below 1e-6 or at least 1e21.
// Digits are never rounded, so large integer IDs stay distinct.
func normalNumber(s string) string {
	body, neg := strings.CutPrefix(s, "-")
	mant, expText, hasExp := strings.Cut(strings.ToLower(body), "e")
	exp := 0
	if hasExp {
		e, err := strconv.Atoi(expText)
		if err != nil {
			return s
		}
		exp = e
	}
	whole, frac, _ := strings.Cut(mant, ".")
	digits := strings.TrimLeft(whole+frac, "0")
	exp -= len(frac)
	if digits == "" {
		return "0"
	}
	trimmed := strings.TrimRight(digits, "0")
	exp += len(digits) - len(trimmed)
	digits = trimmed

	var out string
	switch lead := len(digits) - 1 + exp; {
	case lead < -6 || lead >= 21:
		out = digits[:1]
		if len(digits) > 1 {
			out += "." + digits[1:]
		}
		out += fmt.Sprintf("e%+d", lead)
	case exp >= 0:
		out = digits + strings.Repeat("0", exp)
	case len(digits)+exp > 0:
		point := len(digits) + exp
		out = digits[:point] + "." + digits[point:]
	default:
		out = "0." + strings.Repeat("0", -(len(digits)+exp)) + digits
	}
	if neg {
		out = "-" + out
	}
	return out
}

// Decode parses JSON keeping numbers as json.Number, the form every
// observation and snapshot uses.
func Decode(data []byte, v any) error {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	return dec.Decode(v)
}

// Lookup resolves a dot path such as "labels.severity" or "alerts.0.status"
// in a decoded JSON value. The path "" or "." is the value itself.
func Lookup(v any, path string) (any, bool) {
	if path == "" || path == "." {
		return v, true
	}
	for _, seg := range strings.Split(path, ".") {
		switch node := v.(type) {
		case map[string]any:
			next, ok := node[seg]
			if !ok {
				return nil, false
			}
			v = next
		case []any:
			i, err := strconv.Atoi(seg)
			if err != nil || i < 0 || i >= len(node) {
				return nil, false
			}
			v = node[i]
		default:
			return nil, false
		}
	}
	return v, true
}

// String renders a JSON value for matching and templates: strings as is,
// numbers by value, other scalars in their JSON form, missing or null as "",
// composites as canonical JSON.
func String(v any) string {
	switch x := v.(type) {
	case nil:
		return ""
	case string:
		return x
	case json.Number:
		return normalNumber(x.String())
	case bool:
		return strconv.FormatBool(x)
	case float64:
		if math.IsNaN(x) || math.IsInf(x, 0) {
			return strconv.FormatFloat(x, 'g', -1, 64)
		}
		return normalNumber(strconv.FormatFloat(x, 'g', -1, 64))
	default:
		b, err := Canonical(x)
		if err != nil {
			return fmt.Sprint(x)
		}
		return string(b)
	}
}

// Match holds when every condition holds. Keys are dot paths into the value
// being matched. Compile it with Compile before evaluating.
type Match map[string]Cond

// Cond tests one value. Every set test must pass, and at least one must be set.
type Cond struct {
	Equals *string  `json:"equals,omitempty"`
	In     []string `json:"in,omitempty"`
	Regex  string   `json:"regex,omitempty"`
}

// Matcher is a validated Match with all regular expressions compiled eagerly.
// Construct one with Match.Compile.
type Matcher struct {
	conds []compiledPathCond
}

type compiledPathCond struct {
	path string
	cond compiledCond
}

type compiledCond struct {
	hasEquals bool
	equals    string
	hasIn     bool
	in        []string
	regex     *regexp.Regexp
}

// Compile validates m and compiles all regular expressions eagerly.
func (m Match) Compile() (Matcher, error) {
	if len(m) == 0 {
		return Matcher{}, nil
	}
	paths := slices.Sorted(maps.Keys(m))
	conds := make([]compiledPathCond, 0, len(paths))
	for _, path := range paths {
		c := m[path]
		if c.Equals == nil && c.In == nil && c.Regex == "" {
			return Matcher{}, fmt.Errorf("%q: condition needs equals, in, or regex", path)
		}
		var cc compiledCond
		if c.Equals != nil {
			cc.hasEquals = true
			cc.equals = *c.Equals
		}
		if c.In != nil {
			cc.hasIn = true
			cc.in = slices.Clone(c.In)
		}
		if c.Regex != "" {
			re, err := regexp.Compile(c.Regex)
			if err != nil {
				return Matcher{}, fmt.Errorf("%q: %w", path, err)
			}
			cc.regex = re
		}
		conds = append(conds, compiledPathCond{path: path, cond: cc})
	}
	return Matcher{conds: conds}, nil
}

// Empty reports whether m has no conditions.
func (m Matcher) Empty() bool { return len(m.conds) == 0 }

// Holds reports whether every condition in m holds for v.
func (m Matcher) Holds(v any) bool {
	for _, pc := range m.conds {
		got, _ := Lookup(v, pc.path)
		if !pc.cond.holds(String(got)) {
			return false
		}
	}
	return true
}

func (c compiledCond) holds(s string) bool {
	if c.hasEquals && s != c.equals {
		return false
	}
	if c.hasIn && !slices.Contains(c.in, s) {
		return false
	}
	if c.regex != nil && !c.regex.MatchString(s) {
		return false
	}
	return true
}
