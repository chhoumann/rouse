package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/chhoumann/rouse/internal/api"
	"github.com/chhoumann/rouse/internal/daemon"
	"github.com/chhoumann/rouse/internal/fakegithub"
	"github.com/chhoumann/rouse/internal/target"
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

func TestWatchSentinelFlagsOnWire(t *testing.T) {
	var rawBody []byte
	var rawQuery string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rawQuery = r.URL.RawQuery
		rawBody, _ = io.ReadAll(r.Body)
		var spec api.WatchSpec
		json.Unmarshal(rawBody, &spec)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		json.NewEncoder(w).Encode(api.Watch{ID: "w_1", Subject: "github.pr:" + spec.Ref, Spec: spec})
	}))
	defer srv.Close()
	c := api.NewClient(srv.URL, "", "")

	boolPtr := func(b bool) *bool { return &b }
	intPtr := func(n int) *int { return &n }

	cases := []struct {
		name            string
		args            []string
		wantEmitInitial *bool
		wantMaxNoisy    *int
		wantRawSubstr   string
		wantQuery       string
	}{
		{
			name: "omitted flags stay nil",
			args: []string{"pr", "acme/app#1", "--target", "a"},
		},
		{
			name:      "no-verify sends query param",
			args:      []string{"pr", "acme/app#1", "--target", "a", "--no-verify"},
			wantQuery: "no_verify=true",
		},
		{
			name:            "emit-initial=false after ref sends false",
			args:            []string{"pr", "acme/app#1", "--target", "a", "--emit-initial=false"},
			wantEmitInitial: boolPtr(false),
			wantRawSubstr:   `"emit_initial":false`,
		},
		{
			name:            "emit-initial=false before ref sends false",
			args:            []string{"pr", "--emit-initial=false", "acme/app#1", "--target", "a"},
			wantEmitInitial: boolPtr(false),
			wantRawSubstr:   `"emit_initial":false`,
		},
		{
			name:            "emit-initial true sends true",
			args:            []string{"pr", "acme/app#1", "--target", "a", "--emit-initial"},
			wantEmitInitial: boolPtr(true),
			wantRawSubstr:   `"emit_initial":true`,
		},
		{
			name:          "negative max-noisy-wakes is forwarded",
			args:          []string{"pr", "acme/app#1", "--target", "a", "--max-noisy-wakes", "-5"},
			wantMaxNoisy:  intPtr(-5),
			wantRawSubstr: `"max_noisy_wakes":-5`,
		},
		{
			name:          "zero max-noisy-wakes is forwarded",
			args:          []string{"pr", "acme/app#1", "--target", "a", "--max-noisy-wakes", "0"},
			wantMaxNoisy:  intPtr(0),
			wantRawSubstr: `"max_noisy_wakes":0`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rawBody, rawQuery = nil, ""
			var out bytes.Buffer
			if err := watch(context.Background(), c, tc.args, &out); err != nil {
				t.Fatalf("watch(%v): %v", tc.args, err)
			}
			if rawQuery != tc.wantQuery {
				t.Errorf("query = %q, want %q", rawQuery, tc.wantQuery)
			}
			var got api.WatchSpec
			if err := json.Unmarshal(rawBody, &got); err != nil {
				t.Fatalf("unmarshal sent body %s: %v", rawBody, err)
			}
			if !reflect.DeepEqual(got.Policy.EmitInitial, tc.wantEmitInitial) {
				t.Errorf("EmitInitial = %v, want %v (raw: %s)", got.Policy.EmitInitial, tc.wantEmitInitial, rawBody)
			}
			if !reflect.DeepEqual(got.Policy.MaxNoisyWakes, tc.wantMaxNoisy) {
				t.Errorf("MaxNoisyWakes = %v, want %v (raw: %s)", got.Policy.MaxNoisyWakes, tc.wantMaxNoisy, rawBody)
			}
			if tc.wantRawSubstr != "" && !strings.Contains(string(rawBody), tc.wantRawSubstr) {
				t.Errorf("raw body %s does not contain %s", rawBody, tc.wantRawSubstr)
			}
		})
	}
}

func TestWatchNegativeMaxNoisyWakesRejectedByDaemon(t *testing.T) {
	t.Setenv("ROUSE_TOKEN", "tok")
	t.Setenv("GITHUB_TOKEN", "test")
	gh := fakegithub.New()
	defer gh.Close()
	gh.SetPR("acme/app#1", func(p *fakegithub.PR) { p.HeadSHA = "a1" })
	yes := true
	d, err := daemon.New(daemon.Config{
		DB:           filepath.Join(t.TempDir(), "rouse.db"),
		Listen:       "127.0.0.1:0",
		GitHubAPIURL: gh.URL,
		Targets:      map[string]target.Config{"a": {Type: "exec", Command: []string{"true"}}},
		Defaults:     map[string]api.PolicySpec{"github.pr": {EmitInitial: &yes}},
	}, daemon.Options{Version: "test", Log: slog.New(slog.DiscardHandler)})
	if err != nil {
		t.Fatal(err)
	}
	if err := d.Listen(); err != nil {
		d.Close()
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- d.Serve(ctx) }()
	t.Cleanup(func() {
		cancel()
		<-done
	})

	c := api.NewClient("http://"+d.HTTPAddr(), "tok", "")
	var out bytes.Buffer
	err = watch(context.Background(), c, []string{"pr", "acme/app#1", "--target", "a", "--max-noisy-wakes", "-5"}, &out)
	var apiErr *api.APIError
	if !errors.As(err, &apiErr) || apiErr.Code != http.StatusBadRequest || !strings.Contains(apiErr.Message, "max_noisy_wakes") {
		t.Fatalf("--max-noisy-wakes -5: err = %v, want 400 naming max_noisy_wakes", err)
	}

	out.Reset()
	if err := watch(context.Background(), c, []string{"pr", "acme/app#1", "--target", "a", "--emit-initial=false", "--json"}, &out); err != nil {
		t.Fatalf("--emit-initial=false: %v", err)
	}
	var w api.Watch
	if err := json.Unmarshal(out.Bytes(), &w); err != nil {
		t.Fatalf("decode watch: %v", err)
	}
	if w.Spec.Policy.EmitInitial == nil || *w.Spec.Policy.EmitInitial != false {
		t.Fatalf("stored EmitInitial = %v, want false", w.Spec.Policy.EmitInitial)
	}
}

func TestWatchDefaultIntervalOutput(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var spec api.WatchSpec
		json.NewDecoder(r.Body).Decode(&spec)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		json.NewEncoder(w).Encode(api.Watch{ID: "w_1", Subject: "github.pr:" + spec.Ref, Spec: spec})
	}))
	defer srv.Close()
	c := api.NewClient(srv.URL, "", "")

	var out bytes.Buffer
	if err := watch(context.Background(), c, []string{"pr", "acme/app#1", "--target", "a"}, &out); err != nil {
		t.Fatalf("watch without --interval: %v", err)
	}
	want := "w_1 watching github.pr:acme/app#1 -> a every 60s\n"
	if out.String() != want {
		t.Fatalf("watch output = %q, want %q", out.String(), want)
	}

	out.Reset()
	if err := watch(context.Background(), c, []string{"pr", "acme/app#1", "--target", "a", "--interval", "15s"}, &out); err != nil {
		t.Fatalf("watch with --interval 15s: %v", err)
	}
	wantExplicit := "w_1 watching github.pr:acme/app#1 -> a every 15s\n"
	if out.String() != wantExplicit {
		t.Fatalf("watch output = %q, want %q", out.String(), wantExplicit)
	}
}
