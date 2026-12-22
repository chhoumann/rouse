package transition

import (
	"encoding/json"
	"strings"
	"testing"
)

// referenceKey is the canonical JSON fingerprints are defined by: numbers
// normalized in a copy of v, and encoding/json for the rest.
func referenceKey(v any) (string, error) {
	var normalize func(v any) any
	normalize = func(v any) any {
		switch x := v.(type) {
		case json.Number:
			if !strings.ContainsAny(string(x), "eE") {
				x += "e0" // the same value, past the plain integer shortcut
			}
			return json.Number(normalNumber(string(x)))
		case map[string]any:
			for k, e := range x {
				x[k] = normalize(e)
			}
		case []any:
			for i, e := range x {
				x[i] = normalize(e)
			}
		}
		return v
	}
	b, err := Canonical(normalize(v))
	return string(b), err
}

// Stored fingerprints outlive an upgrade, so appendKey must write exactly the
// bytes encoding/json does.
func FuzzAppendKeyMatchesEncodingJSON(f *testing.F) {
	for _, seed := range []string{
		`null`, `""`, `[]`, `{}`, `true`, `[null,false,{"b":[],"a":{}}]`,
		`{"b":1,"a":1.0,"é":1e0,"A":-0,"":100,"a\u0000":0.10,"<&>":"<&>"}`,
		`["\u2028\u2029","\"\\\/\b\f\n\r\t","\u007f\u0001","日本語 😀","\ud800"]`,
		`[0,-0,0.0,7,-7,00000,10,120,1e20,1e21,123456789012345678901,1234567890123456789012,100000000000000000000,1e-6,1e-7,-1.50,1E+2]`,
	} {
		f.Add([]byte(seed), []byte(`[1]`))
	}
	f.Fuzz(func(t *testing.T, rawA, rawB []byte) {
		var a, b any
		if Decode(rawA, &a) != nil {
			t.Skip()
		}
		got, err := appendKey([]byte("x"), a)
		var ref any
		Decode(rawA, &ref)
		want, refErr := referenceKey(ref)
		if (err != nil) != (refErr != nil) || (err == nil && string(got) != "x"+want) {
			t.Fatalf("appendKey = %q, %v; want %q, %v", got, err, want, refErr)
		}
		if Decode(rawB, &b) != nil || err != nil {
			return
		}
		bk, err := appendKey(nil, b)
		if err == nil && sameValue(a, b) != (string(bk) == want) {
			t.Fatalf("sameValue(%s, %s) = %v disagrees with their keys", rawA, rawB, sameValue(a, b))
		}
	})
}
