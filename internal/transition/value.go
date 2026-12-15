package transition

import (
	"bytes"
	"encoding/json"
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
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
		return strconv.FormatFloat(x, 'f', -1, 64)
	default:
		b, err := Canonical(x)
		if err != nil {
			return fmt.Sprint(x)
		}
		return string(b)
	}
}

// Match holds when every condition holds. Keys are dot paths into the value
// being matched.
type Match map[string]Cond

// Cond tests one value. Every set test must pass, and at least one must be set.
type Cond struct {
	Equals *string  `json:"equals,omitempty"`
	In     []string `json:"in,omitempty"`
	Regex  string   `json:"regex,omitempty"`
}

func (m Match) Validate() error {
	for path, c := range m {
		if c.Equals == nil && c.In == nil && c.Regex == "" {
			return fmt.Errorf("%q: condition needs equals, in, or regex", path)
		}
		if c.Regex != "" {
			if _, err := compile(c.Regex); err != nil {
				return fmt.Errorf("%q: %w", path, err)
			}
		}
	}
	return nil
}

func (m Match) Holds(v any) bool {
	for path, c := range m {
		got, _ := Lookup(v, path)
		if !c.holds(String(got)) {
			return false
		}
	}
	return true
}

func (c Cond) holds(s string) bool {
	if c.Equals != nil && s != *c.Equals {
		return false
	}
	if c.In != nil && !slices.Contains(c.In, s) {
		return false
	}
	if c.Regex != "" {
		re, err := compile(c.Regex)
		if err != nil || !re.MatchString(s) {
			return false
		}
	}
	return true
}

var regexps = struct {
	sync.Mutex
	m map[string]*regexp.Regexp
}{m: map[string]*regexp.Regexp{}}

func compile(pattern string) (*regexp.Regexp, error) {
	regexps.Lock()
	defer regexps.Unlock()
	if re, ok := regexps.m[pattern]; ok {
		return re, nil
	}
	re, err := regexp.Compile(pattern)
	if err != nil {
		return nil, err
	}
	regexps.m[pattern] = re
	return re, nil
}
