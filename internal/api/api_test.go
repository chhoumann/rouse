package api

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"

	"github.com/chhoumann/rouse/internal/transition"
)

func TestNewClientTrimsTrailingSlashOnPOST(t *testing.T) {
	mux := http.NewServeMux()
	var gotMethod, gotPath string
	var gotBody WatchSpec
	mux.HandleFunc("POST /api/v1/watches", func(w http.ResponseWriter, r *http.Request) {
		gotMethod, gotPath = r.Method, r.URL.Path
		data, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("read body: %v", err)
		}
		if err := json.Unmarshal(data, &gotBody); err != nil {
			t.Errorf("unmarshal body: %v", err)
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		json.NewEncoder(w).Encode(Watch{ID: "w_1", Spec: gotBody})
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	for _, suffix := range []string{"", "/", "///"} {
		gotMethod, gotPath, gotBody = "", "", WatchSpec{}
		c := NewClient(srv.URL+suffix, "tok", "")
		var out Watch
		in := WatchSpec{Kind: "github.pr", Ref: "acme/app#1", Target: "bot"}
		if err := c.Do(context.Background(), http.MethodPost, "/api/v1/watches", nil, in, &out); err != nil {
			t.Fatalf("suffix %q: Do failed: %v", suffix, err)
		}
		if gotMethod != http.MethodPost || gotPath != "/api/v1/watches" || gotBody.Ref != "acme/app#1" || out.ID != "w_1" {
			t.Fatalf("suffix %q: got %s %s body=%+v out=%+v", suffix, gotMethod, gotPath, gotBody, out)
		}
	}
}

func TestPolicySpecOverLayering(t *testing.T) {
	boolPtr := func(b bool) *bool { return &b }
	intPtr := func(n int) *int { return &n }

	base := PolicySpec{
		Noisy:         []string{"comments", "reviews"},
		Quiet:         []string{"checks"},
		Ignore:        []transition.Filter{{Field: "comments", Match: transition.Match{"author": {Regex: `\[bot\]$`}}}},
		EmitInitial:   boolPtr(true),
		MaxNoisyWakes: intPtr(3),
		Cooldown:      "5m",
		EmitWhen:      transition.Match{"state": {In: []string{"open"}}},
		SuppressWhen:  transition.Match{"draft": {In: []string{"true"}}},
		AutoComplete:  transition.Match{"state": {In: []string{"merged"}}},
	}

	t.Run("nil inherits everything", func(t *testing.T) {
		got := (PolicySpec{}).Over(base)
		if !reflect.DeepEqual(got, base) {
			t.Fatalf("empty over base:\ngot  %+v\nwant %+v", got, base)
		}
	})

	t.Run("empty slices clear inherited lists", func(t *testing.T) {
		got := PolicySpec{Noisy: []string{}, Quiet: []string{}}.Over(base)
		if got.Noisy == nil || len(got.Noisy) != 0 {
			t.Fatalf("Noisy = %#v, want non-nil empty slice", got.Noisy)
		}
		if got.Quiet == nil || len(got.Quiet) != 0 {
			t.Fatalf("Quiet = %#v, want non-nil empty slice", got.Quiet)
		}
	})

	t.Run("setting noisy strips overlapping quiet without mutating base", func(t *testing.T) {
		got := PolicySpec{Noisy: []string{"checks"}}.Over(base)
		if !reflect.DeepEqual(got.Noisy, []string{"checks"}) {
			t.Fatalf("Noisy = %v", got.Noisy)
		}
		if len(got.Quiet) != 0 {
			t.Fatalf("Quiet = %v, want checks removed", got.Quiet)
		}
		if !reflect.DeepEqual(base.Quiet, []string{"checks"}) {
			t.Fatalf("base.Quiet mutated to %v", base.Quiet)
		}
	})

	t.Run("setting quiet strips overlapping noisy", func(t *testing.T) {
		got := PolicySpec{Quiet: []string{"comments"}}.Over(base)
		if !reflect.DeepEqual(got.Noisy, []string{"reviews"}) || !reflect.DeepEqual(got.Quiet, []string{"comments"}) {
			t.Fatalf("Noisy=%v Quiet=%v", got.Noisy, got.Quiet)
		}
	})

	t.Run("false and zero pointers override true and nonzero", func(t *testing.T) {
		got := PolicySpec{EmitInitial: boolPtr(false), MaxNoisyWakes: intPtr(0)}.Over(base)
		if got.EmitInitial == nil || *got.EmitInitial != false {
			t.Fatalf("EmitInitial = %v, want false", got.EmitInitial)
		}
		if got.MaxNoisyWakes == nil || *got.MaxNoisyWakes != 0 {
			t.Fatalf("MaxNoisyWakes = %v, want 0", got.MaxNoisyWakes)
		}
		if got.Cooldown != "5m" || got.EmitWhen == nil || got.SuppressWhen == nil || got.AutoComplete == nil {
			t.Fatalf("partial override clobbered unrelated fields: %+v", got)
		}
	})

	t.Run("ignore appends without mutating base", func(t *testing.T) {
		extra := transition.Filter{Field: "checks", Match: transition.Match{"key": {Regex: "^flaky$"}}}
		got := PolicySpec{Ignore: []transition.Filter{extra}}.Over(base)
		if len(got.Ignore) != 2 || got.Ignore[1].Field != "checks" {
			t.Fatalf("Ignore = %+v", got.Ignore)
		}
		if len(base.Ignore) != 1 {
			t.Fatalf("base.Ignore mutated to len %d", len(base.Ignore))
		}
	})
}
