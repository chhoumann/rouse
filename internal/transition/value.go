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

// appendKey appends the canonical JSON of v to b with every number spelled by
// value, so equal values have equal keys. It writes decoded JSON directly,
// byte for byte what Canonical writes, since stored fingerprints hash it. A
// nil list or map is the null the store writes for it.
func appendKey(b []byte, v any) ([]byte, error) {
	var err error
	switch x := v.(type) {
	case nil:
		return append(b, "null"...), nil
	case bool:
		return strconv.AppendBool(b, x), nil
	case string:
		return appendString(b, x)
	case json.Number:
		if plainInteger(string(x)) {
			return append(b, x...), nil
		}
		v = json.Number(normalNumber(string(x)))
	case Observation:
		return appendKey(b, map[string]any(x))
	case map[string]any:
		if x == nil {
			return append(b, "null"...), nil
		}
		b = append(b, '{')
		keys := slices.AppendSeq(make([]string, 0, len(x)), maps.Keys(x))
		slices.Sort(keys)
		for i, k := range keys {
			if i > 0 {
				b = append(b, ',')
			}
			if b, err = appendString(b, k); err != nil {
				return nil, err
			}
			if b, err = appendKey(append(b, ':'), x[k]); err != nil {
				return nil, err
			}
		}
		return append(b, '}'), nil
	case []any:
		if x == nil {
			return append(b, "null"...), nil
		}
		b = append(b, '[')
		for i, e := range x {
			if i > 0 {
				b = append(b, ',')
			}
			if b, err = appendKey(b, e); err != nil {
				return nil, err
			}
		}
		return append(b, ']'), nil
	}
	raw, err := Canonical(v)
	return append(b, raw...), err
}

// appendString copies printable ASCII with nothing to escape, and leaves the
// rest to encoding/json.
func appendString(b []byte, s string) ([]byte, error) {
	for i := range len(s) {
		if c := s[i]; c < ' ' || c > '~' || c == '"' || c == '\\' {
			raw, err := Canonical(s)
			return append(b, raw...), err
		}
	}
	return append(append(append(b, '"'), s...), '"'), nil
}

// sameValue reports whether a and b, which the fingerprint already encoded,
// have the same key. It encodes only leaves that differ in spelling.
func sameValue(a, b any) bool {
	switch x := a.(type) {
	case string:
		if y, ok := b.(string); ok && x == y {
			return true
		}
	case json.Number:
		if y, ok := b.(json.Number); ok && x == y {
			return true
		}
	case map[string]any:
		if y, ok := b.(map[string]any); ok && x != nil && y != nil {
			return maps.EqualFunc(x, y, sameValue)
		}
	case []any:
		if y, ok := b.([]any); ok && x != nil && y != nil {
			return slices.EqualFunc(x, y, sameValue)
		}
	}
	ak, _ := appendKey(nil, a)
	bk, _ := appendKey(nil, b)
	return bytes.Equal(ak, bk)
}

// plainInteger reports whether normalNumber(s) is s: a non-negative integer
// below 1e21 without leading zeros, such as an ID.
func plainInteger(s string) bool {
	if s == "" || len(s) > 21 || (s[0] == '0' && len(s) > 1) {
		return false
	}
	for i := range len(s) {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

// normalNumber spells a JSON number exactly, the way encoding/json spells a
// float64: no exponent unless the magnitude is below 1e-6 or at least 1e21.
// Digits are never rounded, so large integer IDs stay distinct.
func normalNumber(s string) string {
	if plainInteger(s) {
		return s
	}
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
	for seg := range strings.SplitSeq(path, ".") {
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
