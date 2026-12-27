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
	"strconv"
	"strings"
	"testing"
	"time"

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
	}, daemon.Options{Version: "test", Log: slog.New(slog.DiscardHandler), Spans: io.Discard})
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

func TestWatchNewPrimitiveFlagsOnWireAndValidation(t *testing.T) {
	var gotSpec api.WatchSpec
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		json.NewDecoder(r.Body).Decode(&gotSpec)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		json.NewEncoder(w).Encode(api.Watch{
			ID:        "w_cb",
			Subject:   "http.json:" + gotSpec.Ref,
			Ref:       gotSpec.ExternalRef,
			Spec:      gotSpec,
			ExpiresAt: time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC),
		})
	}))
	defer srv.Close()
	c := api.NewClient(srv.URL, "", "")

	var out bytes.Buffer
	err := watch(context.Background(), c, []string{
		"http", "https://src.example.com/job/1",
		"--field", "status=status",
		"--ref", "corr-99",
		"--ttl", "15m",
		"--webhook-target", "api_cb",
		"--webhook-url", "https://cb.example.com/done",
		"--webhook-method", "PUT",
		"--webhook-header", "X-Source: ci",
		"--webhook-body", `{"ok":true,"delivery_id":"{{delivery_id}}"}`,
		"--webhook-expire-body", `{"ok":false,"delivery_id":"{{delivery_id}}"}`,
	}, &out)
	if err != nil {
		t.Fatalf("watch with webhook+ttl+ref: %v", err)
	}
	if gotSpec.ExternalRef != "corr-99" || gotSpec.TTL != "15m" || gotSpec.Target != "" || gotSpec.Webhook == nil {
		t.Fatalf("sent spec = %+v", gotSpec)
	}
	wb := gotSpec.Webhook
	if wb.Target != "api_cb" || wb.URL != "https://cb.example.com/done" || wb.Method != "PUT" || wb.Headers["X-Source"] != "ci" ||
		string(wb.Body) != `{"ok":true,"delivery_id":"{{delivery_id}}"}` ||
		string(wb.ExpireBody) != `{"ok":false,"delivery_id":"{{delivery_id}}"}` {
		t.Fatalf("sent webhook = %+v", wb)
	}
	if !strings.Contains(out.String(), "api_cb(https://cb.example.com/done)") || !strings.Contains(out.String(), "ref=corr-99") {
		t.Fatalf("watch output = %q", out.String())
	}

	// Usage validation errors return usageError (exit 2).
	for _, bad := range [][]string{
		{"pr", "acme/app#1"}, // neither --target, --webhook-target, nor --webhook-url
		{"pr", "acme/app#1", "--target", "a", "--webhook-method", "PUT"},                                     // --webhook-* without --webhook-target/--webhook-url
		{"pr", "acme/app#1", "--target", "a", "--webhook-target", "a"},                                       // duplicate target name
		{"pr", "acme/app#1", "--target", "a", "--ttl", "5m", "--expires-at", "2027-01-01T00:00:00Z"},         // both ttl and expires-at
		{"pr", "acme/app#1", "--target", "a", "--ttl", "-1s"},                                                // non-positive ttl
		{"pr", "acme/app#1", "--target", "a", "--expires-at", "not-a-timestamp"},                             // invalid expires-at
		{"pr", "acme/app#1", "--webhook-url", "https://cb.example.com", "--webhook-body", "{bad"},            // invalid body json
		{"pr", "acme/app#1", "--webhook-url", "https://cb.example.com", "--webhook-expire-body", "{bad"},     // invalid expire body json
		{"pr", "acme/app#1", "--webhook-url", "https://cb.example.com", "--webhook-header", "missing-colon"}, // bad header syntax
	} {
		out.Reset()
		err := watch(context.Background(), c, bad, &out)
		var u usageError
		if !errors.As(err, &u) {
			t.Errorf("watch(%v): err = %v, want usageError", bad, err)
		}
	}
}

func TestUnwatchByRefAndIfExists(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("DELETE /api/v1/watches", func(w http.ResponseWriter, r *http.Request) {
		ref := r.URL.Query().Get("ref")
		res := api.CancelByRefResult{Ref: ref, Cancelled: 0, IDs: []string{}}
		if ref == "active-ref" {
			res.Cancelled = 1
			res.IDs = []string{"w_1"}
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(res)
	})
	mux.HandleFunc("DELETE /api/v1/watches/{id}", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNotFound)
		json.NewEncoder(w).Encode(api.Error{Error: "not found"})
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()
	c := api.NewClient(srv.URL, "", "")

	var out bytes.Buffer
	if err := unwatch(context.Background(), c, []string{"--ref", "active-ref", "--json"}, &out); err != nil {
		t.Fatalf("unwatch --ref active-ref: %v", err)
	}
	var res api.CancelByRefResult
	if err := json.Unmarshal(out.Bytes(), &res); err != nil || res.Cancelled != 1 || res.IDs[0] != "w_1" {
		t.Fatalf("unwatch --ref json = %s (%v)", out.String(), err)
	}

	out.Reset()
	if err := unwatch(context.Background(), c, []string{"--ref", "missing-ref", "--json"}, &out); err != nil {
		t.Fatalf("unwatch --ref missing-ref: %v", err)
	}
	if err := json.Unmarshal(out.Bytes(), &res); err != nil || res.Cancelled != 0 || len(res.IDs) != 0 {
		t.Fatalf("unwatch --ref missing json = %s (%v)", out.String(), err)
	}

	out.Reset()
	if err := unwatch(context.Background(), c, []string{"w_gone", "--if-exists", "--json"}, &out); err != nil {
		t.Fatalf("unwatch w_gone --if-exists: %v", err)
	}
	if !strings.Contains(out.String(), `"removed": false`) {
		t.Fatalf("unwatch --if-exists json = %s", out.String())
	}

	for _, bad := range [][]string{
		{},
		{"w_1", "--ref", "r"},
		{"--ref", ""},
	} {
		out.Reset()
		err := unwatch(context.Background(), c, bad, &out)
		var u usageError
		if !errors.As(err, &u) {
			t.Errorf("unwatch(%v): err = %v, want usageError", bad, err)
		}
	}
}

func TestShowOmitsInheritedWebhookTargetMethod(t *testing.T) {
	watches := map[string]api.Watch{
		"w_inherited": {
			ID: "w_inherited", Status: "active", Subject: "http.json:https://src.example.com", Origin: "api",
			Spec:      api.WatchSpec{Kind: "http.json", Webhook: &target.WebhookSpec{Target: "api_sink", URL: "https://cb.example.com/1"}},
			CreatedAt: time.Date(2026, 12, 19, 0, 0, 0, 0, time.UTC),
		},
		"w_override": {
			ID: "w_override", Status: "active", Subject: "http.json:https://src.example.com", Origin: "api",
			Spec:      api.WatchSpec{Kind: "http.json", Webhook: &target.WebhookSpec{Target: "api_sink", URL: "https://cb.example.com/1", Method: "PUT"}},
			CreatedAt: time.Date(2026, 12, 19, 0, 0, 0, 0, time.UTC),
		},
		"w_standalone": {
			ID: "w_standalone", Status: "active", Subject: "http.json:https://src.example.com", Origin: "api",
			Spec:      api.WatchSpec{Kind: "http.json", Webhook: &target.WebhookSpec{URL: "https://cb.example.com/1"}},
			CreatedAt: time.Date(2026, 12, 19, 0, 0, 0, 0, time.UTC),
		},
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id := strings.TrimPrefix(r.URL.Path, "/api/v1/watches/")
		json.NewEncoder(w).Encode(watches[id])
	}))
	defer srv.Close()
	c := api.NewClient(srv.URL, "", "")

	var out bytes.Buffer
	if err := show(context.Background(), c, []string{"w_inherited"}, &out); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out.String(), "webhook     api_sink https://cb.example.com/1\n") || strings.Contains(out.String(), "POST") {
		t.Fatalf("show w_inherited:\n%s", out.String())
	}

	out.Reset()
	if err := show(context.Background(), c, []string{"w_override"}, &out); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out.String(), "webhook     api_sink PUT https://cb.example.com/1\n") {
		t.Fatalf("show w_override:\n%s", out.String())
	}

	out.Reset()
	if err := show(context.Background(), c, []string{"w_standalone"}, &out); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out.String(), "webhook     POST https://cb.example.com/1\n") {
		t.Fatalf("show w_standalone:\n%s", out.String())
	}
}

// The pages a user walks with the hints of the CLI cover every event once.
func TestEventsPagesFollowTheHints(t *testing.T) {
	const n = 45
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		atoi := func(name string, fallback int) int {
			if v, err := strconv.Atoi(q.Get(name)); err == nil {
				return v
			}
			return fallback
		}
		limit, before, after := atoi("limit", -1), atoi("before_id", n+1), atoi("after_id", -1)
		if limit == 0 {
			limit = n
		}
		out := []api.Event{}
		header, id, step, end := api.HeaderNextBeforeID, before-1, -1, 0
		if after >= 0 {
			header, id, step, end = api.HeaderNextAfterID, after+1, 1, n+1
		}
		for ; id != end && len(out) < limit; id += step {
			out = append(out, api.Event{ID: int64(id), Kind: "noisy"})
		}
		if id != end {
			w.Header().Set(api.HeaderHasMore, "true")
			w.Header().Set(header, strconv.FormatInt(out[len(out)-1].ID, 10))
		}
		json.NewEncoder(w).Encode(out)
	}))
	defer srv.Close()
	c := api.NewClient(srv.URL, "", "")
	for _, first := range [][]string{{}, {"--after", "0"}, {"--all"}} {
		seen := map[string]int{}
		args, pages := first, 0
		for {
			var out bytes.Buffer
			if err := events(context.Background(), c, args, &out); err != nil {
				t.Fatal(err)
			}
			pages++
			var hint []string
			for _, line := range strings.Split(strings.TrimSpace(out.String()), "\n")[1:] {
				fields := strings.Fields(line)
				if fields[0] == "more" {
					hint = []string{fields[2], strings.TrimSuffix(fields[3], ",")}
				} else {
					seen[fields[0]]++
				}
			}
			if hint == nil {
				break
			}
			args = hint
		}
		if len(seen) != n || pages != map[bool]int{true: 1, false: 3}[len(first) == 1] {
			t.Errorf("%v: %d events in %d pages", first, len(seen), pages)
		}
		for id, times := range seen {
			if times != 1 {
				t.Errorf("%v: event %s came %d times", first, id, times)
			}
		}
	}
	for _, args := range [][]string{{"--limit", "0"}, {"--limit", "5", "--all"}, {"--before", "0"}, {"--after", "-1"}} {
		if err := events(context.Background(), c, args, io.Discard); err == nil {
			t.Errorf("events accepted %v", args)
		}
	}
}

func TestUpdateAndStatusRateLimitCLI(t *testing.T) {
	nextPoll := time.Date(2026, 12, 27, 10, 0, 0, 0, time.UTC)
	resetAt := time.Date(2026, 12, 27, 10, 30, 0, 0, time.UTC)
	var gotPatch api.WatchPatch
	var paused bool
	mux := http.NewServeMux()
	mux.HandleFunc("PATCH /api/v1/watches/{id}", func(w http.ResponseWriter, r *http.Request) {
		if r.PathValue("id") == "w_missing" {
			w.WriteHeader(http.StatusNotFound)
			json.NewEncoder(w).Encode(api.Error{Error: "not found"})
			return
		}
		json.NewDecoder(r.Body).Decode(&gotPatch)
		json.NewEncoder(w).Encode(api.Watch{
			ID:         r.PathValue("id"),
			Subject:    "github.issue:acme/app#7",
			Status:     "active",
			Origin:     "api",
			Spec:       api.WatchSpec{Kind: "github.issue", Ref: "acme/app#7", Interval: gotPatch.Interval},
			NextPollAt: nextPoll,
		})
	})
	mux.HandleFunc("GET /api/v1/status", func(w http.ResponseWriter, r *http.Request) {
		rem := 4200
		if paused {
			rem = 0
		}
		st := api.Status{
			Version:   "test",
			StartedAt: time.Now().Add(-time.Minute),
			DB:        "/tmp/rouse.db",
			Watches:   map[string]int{"active": 1},
			Outbox:    map[string]int{},
			RateLimit: api.RateLimitHealth{
				Paused:    paused,
				Limit:     5000,
				Remaining: &rem,
				ResetAt:   resetAt,
			},
		}
		if paused {
			st.RateLimit.RateLimitedUntil = resetAt
		}
		json.NewEncoder(w).Encode(st)
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()
	c := api.NewClient(srv.URL, "", "")

	var out bytes.Buffer
	if err := update(context.Background(), c, []string{"w_1", "--interval", "1h"}, &out); err != nil {
		t.Fatalf("update: %v", err)
	}
	if gotPatch.Interval != "1h" || !strings.Contains(out.String(), "updated w_1 (github.issue:acme/app#7) interval=1h next_poll=2026-12-27T10:00:00Z") {
		t.Fatalf("update got patch=%+v out=%q", gotPatch, out.String())
	}

	out.Reset()
	if err := update(context.Background(), c, []string{"w_1", "--interval", "30m", "--json"}, &out); err != nil {
		t.Fatalf("update --json: %v", err)
	}
	var w api.Watch
	if err := json.Unmarshal(out.Bytes(), &w); err != nil || w.ID != "w_1" || w.Spec.Interval != "30m" {
		t.Fatalf("update --json = %s (%v)", out.String(), err)
	}

	if err := update(context.Background(), c, []string{"w_missing", "--interval", "1h"}, io.Discard); err == nil || !strings.Contains(err.Error(), "no watch w_missing") {
		t.Fatalf("update missing: err = %v", err)
	}
	for _, bad := range [][]string{{}, {"w_1"}, {"w_1", "--interval", "0s"}, {"w_1", "--interval", "bad"}, {"w_1", "w_2", "--interval", "1h"}} {
		err := update(context.Background(), c, bad, io.Discard)
		var u usageError
		if !errors.As(err, &u) {
			t.Errorf("update(%v): err = %v, want usageError", bad, err)
		}
	}

	// Status human-readable output for healthy and paused rate-limit states.
	out.Reset()
	if err := status(context.Background(), c, nil, &out); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out.String(), "github   4200/5000 remaining (resets 2026-12-27T10:30:00Z)") {
		t.Fatalf("healthy status output:\n%s", out.String())
	}

	paused = true
	out.Reset()
	if err := status(context.Background(), c, nil, &out); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out.String(), "github   rate limited until 2026-12-27T10:30:00Z (0/5000 remaining)") {
		t.Fatalf("paused status output:\n%s", out.String())
	}
}
