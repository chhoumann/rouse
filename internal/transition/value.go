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
// escaping, no trailing newline. Equal values always encode to equal bytes.
func Canonical(v any) ([]byte, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return nil, err
	}
	return bytes.TrimSuffix(buf.Bytes(), []byte("\n")), nil
}

// Observations come from decoded JSON, so encoding them cannot fail.
func mustCanonical(v any) []byte {
	b, err := Canonical(v)
	if err != nil {
		panic(fmt.Sprintf("transition: value is not JSON: %v", err))
	}
	return b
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
// scalars in their JSON form, missing or null as "", composites as canonical JSON.
func String(v any) string {
	switch x := v.(type) {
	case nil:
		return ""
	case string:
		return x
	case json.Number:
		return x.String()
	case bool:
		return strconv.FormatBool(x)
	case float64:
		return strconv.FormatFloat(x, 'f', -1, 64)
	default:
		return string(mustCanonical(x))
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

// Validate reports empty conditions and bad regular expressions.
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

// Holds reports whether every condition holds on v.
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

var regexps sync.Map // pattern -> *regexp.Regexp

func compile(pattern string) (*regexp.Regexp, error) {
	if re, ok := regexps.Load(pattern); ok {
		return re.(*regexp.Regexp), nil
	}
	re, err := regexp.Compile(pattern)
	if err != nil {
		return nil, err
	}
	regexps.Store(pattern, re)
	return re, nil
}
