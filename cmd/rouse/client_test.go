package main

import (
	"reflect"
	"testing"

	"github.com/chhoumann/rouse/internal/transition"
)

func TestParseIgnore(t *testing.T) {
	eq := func(s string) transition.Cond { return transition.Cond{Equals: &s} }
	for in, want := range map[string]transition.Filter{
		"items.a=b~^skip$":      {Field: "items", Match: transition.Match{"a=b": {Regex: "^skip$"}}},
		"comments.body~foo=bar": {Field: "comments", Match: transition.Match{"body": {Regex: "foo=bar"}}},
		"checks.value=skipped":  {Field: "checks", Match: transition.Match{"value": eq("skipped")}},
	} {
		got, ok := parseIgnore(in)
		if !ok || !reflect.DeepEqual(got, want) {
			t.Errorf("parseIgnore(%q) = %+v, %v; want %+v", in, got, ok, want)
		}
	}
	for _, bad := range []string{".body~x", "checks.key=", "checks=lint", "checks.value"} {
		if got, ok := parseIgnore(bad); ok {
			t.Errorf("parseIgnore(%q) accepted: %+v", bad, got)
		}
	}
}
