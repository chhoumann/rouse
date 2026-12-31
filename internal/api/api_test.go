package api

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/chhoumann/rouse/internal/transition"
)

func TestNewClientTrimsTrailingSlashOnPOSTAndDELETE(t *testing.T) {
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
	mux.HandleFunc("DELETE /api/v1/watches/{id}", func(w http.ResponseWriter, r *http.Request) {
		gotMethod, gotPath = r.Method, r.URL.Path
		w.WriteHeader(http.StatusNoContent)
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	for _, suffix := range []string{"", "/", "///"} {
		c := NewClient(srv.URL+suffix, "tok", "")

		gotMethod, gotPath, gotBody = "", "", WatchSpec{}
		in := WatchSpec{Kind: "github.pr", Ref: "acme/app#1", Target: "bot"}
		out, err := c.AddWatch(context.Background(), in, AddWatchOptions{})
		if err != nil {
			t.Fatalf("suffix %q: AddWatch failed: %v", suffix, err)
		}
		if gotMethod != http.MethodPost || gotPath != "/api/v1/watches" || gotBody.Ref != "acme/app#1" || out.ID != "w_1" {
			t.Fatalf("suffix %q: got %s %s body=%+v out=%+v", suffix, gotMethod, gotPath, gotBody, out)
		}

		gotMethod, gotPath = "", ""
		if err := c.DeleteWatch(context.Background(), "w_1"); err != nil {
			t.Fatalf("suffix %q: DeleteWatch failed: %v", suffix, err)
		}
		if gotMethod != http.MethodDelete || gotPath != "/api/v1/watches/w_1" {
			t.Fatalf("suffix %q: delete got %s %s", suffix, gotMethod, gotPath)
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

func TestResolveDefaultsAndValidation(t *testing.T) {
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	boolPtr := func(b bool) *bool { return &b }
	intPtr := func(n int) *int { return &n }

	t.Run("owns built-in watch defaults", func(t *testing.T) {
		p, err := Resolve(PolicySpec{Noisy: []string{"n"}})
		if err != nil {
			t.Fatalf("Resolve: %v", err)
		}
		// Baseline is silent by default (emit_initial=false).
		snap, tr, err := transition.Evaluate(transition.Snapshot{}, transition.Observation{"n": 0}, p, t0)
		if err != nil || tr != nil {
			t.Fatalf("baseline: tr=%+v err=%v, want silent baseline", tr, err)
		}
		// Nothing caps noisy wakes unless a layer does.
		wakes := 0
		for i := 1; i <= 10; i++ {
			snap, tr, err = transition.Evaluate(snap, transition.Observation{"n": i}, p, t0)
			if err != nil {
				t.Fatal(err)
			}
			if tr != nil {
				wakes++
			}
		}
		if wakes != 10 {
			t.Fatalf("%d of 10 noisy changes woke", wakes)
		}
	})

	t.Run("RouteDefaults sets emit_initial true and can be overridden to false", func(t *testing.T) {
		p, err := Resolve(RouteDefaults())
		if err != nil {
			t.Fatalf("Resolve(RouteDefaults()): %v", err)
		}
		if _, tr, err := transition.Evaluate(transition.Snapshot{}, transition.Observation{"s": "firing"}, p, t0); err != nil || tr == nil || tr.Kind != transition.Initial {
			t.Fatalf("route baseline: tr=%+v err=%v, want initial wake", tr, err)
		}

		pOff, err := Resolve(RouteDefaults(), PolicySpec{EmitInitial: boolPtr(false)})
		if err != nil {
			t.Fatalf("Resolve(RouteDefaults(), false): %v", err)
		}
		if _, tr, err := transition.Evaluate(transition.Snapshot{}, transition.Observation{"s": "firing"}, pOff, t0); err != nil || tr != nil {
			t.Fatalf("overridden route baseline: tr=%+v err=%v, want silent", tr, err)
		}
	})

	t.Run("layers kind, config defaults, and watch overrides", func(t *testing.T) {
		kindDefaults := PolicySpec{Noisy: []string{"comments"}, Quiet: []string{"checks"}}
		configDefaults := PolicySpec{MaxNoisyWakes: intPtr(1), EmitInitial: boolPtr(true)}
		watchOverride := PolicySpec{EmitInitial: boolPtr(false), Quiet: []string{}}

		p, err := Resolve(kindDefaults, configDefaults, watchOverride)
		if err != nil {
			t.Fatalf("Resolve: %v", err)
		}
		snap, tr, err := transition.Evaluate(transition.Snapshot{}, transition.Observation{"checks": "a", "comments": 0}, p, t0)
		if err != nil || tr != nil {
			t.Fatalf("baseline with emit_initial=false override: tr=%+v err=%v", tr, err)
		}
		// Quiet was cleared with [], so checks is substantive now.
		snap, tr, err = transition.Evaluate(snap, transition.Observation{"checks": "b", "comments": 0}, p, t0)
		if err != nil || tr == nil || tr.Kind != transition.Substantive {
			t.Fatalf("checks after clearing quiet: tr=%+v err=%v, want substantive", tr, err)
		}
		// MaxNoisyWakes from configDefaults is 1.
		snap, tr, err = transition.Evaluate(snap, transition.Observation{"checks": "b", "comments": 1}, p, t0)
		if err != nil || tr == nil || tr.Kind != transition.Noisy {
			t.Fatalf("first noisy wake: tr=%+v err=%v", tr, err)
		}
		if _, tr, err = transition.Evaluate(snap, transition.Observation{"checks": "b", "comments": 2}, p, t0); err != nil || tr != nil {
			t.Fatalf("second noisy wake past cap=1: tr=%+v err=%v", tr, err)
		}
	})

	t.Run("rejects invalid regexes and bad fields eagerly", func(t *testing.T) {
		cases := map[string]PolicySpec{
			"bad ignore regex":        {Ignore: []transition.Filter{{Field: "comments", Match: transition.Match{"body": {Regex: "[unclosed"}}}}},
			"bad emit_when regex":     {EmitWhen: transition.Match{"state": {Regex: "("}}},
			"bad suppress_when regex": {SuppressWhen: transition.Match{"state": {Regex: "*bad"}}},
			"bad auto_complete regex": {AutoComplete: transition.Match{"state": {Regex: "(?P<bad"}}},
			"bad cooldown":            {Cooldown: "soon"},
			"negative cooldown":       {Cooldown: "-5s"},
			"negative max_noisy":      {MaxNoisyWakes: intPtr(-1)},
			"both noisy and quiet":    {Noisy: []string{"checks"}, Quiet: []string{"checks"}},
		}
		for name, spec := range cases {
			if _, err := Resolve(spec); err == nil {
				t.Errorf("%s: Resolve accepted invalid spec", name)
			}
		}
	})
}

func TestClientTypedMethods(t *testing.T) {
	mux := http.NewServeMux()
	checkAuth := func(r *http.Request) {
		if got := r.Header.Get("Authorization"); got != "Bearer secret-tok" {
			t.Errorf("%s %s: Authorization = %q, want Bearer secret-tok", r.Method, r.URL.Path, got)
		}
	}

	var gotAddWatchQuery string
	mux.HandleFunc("POST /api/v1/watches", func(w http.ResponseWriter, r *http.Request) {
		checkAuth(r)
		gotAddWatchQuery = r.URL.RawQuery
		var spec WatchSpec
		if err := json.NewDecoder(r.Body).Decode(&spec); err != nil {
			t.Errorf("decode AddWatch: %v", err)
		}
		w.WriteHeader(http.StatusCreated)
		json.NewEncoder(w).Encode(Watch{ID: "w_abc", Subject: "github.pr:" + spec.Ref, Status: "active", Spec: spec})
	})
	mux.HandleFunc("GET /api/v1/watches", func(w http.ResponseWriter, r *http.Request) {
		checkAuth(r)
		q := r.URL.Query()
		if ref, st := q.Get("ref"), q.Get("status"); ref != "" || st != "" {
			json.NewEncoder(w).Encode([]Watch{{ID: "w_ref", Ref: ref, Status: st}})
			return
		}
		json.NewEncoder(w).Encode([]Watch{{ID: "w_1"}, {ID: "w_2"}})
	})
	mux.HandleFunc("DELETE /api/v1/watches", func(w http.ResponseWriter, r *http.Request) {
		checkAuth(r)
		ref := r.URL.Query().Get("ref")
		json.NewEncoder(w).Encode(CancelByRefResult{Ref: ref, Cancelled: 2, IDs: []string{"w_a", "w_b"}})
	})
	var gotWatchEscapedPath string
	mux.HandleFunc("GET /api/v1/watches/{id}", func(w http.ResponseWriter, r *http.Request) {
		checkAuth(r)
		gotWatchEscapedPath = r.URL.EscapedPath()
		if r.PathValue("id") == "missing" {
			w.WriteHeader(http.StatusNotFound)
			json.NewEncoder(w).Encode(Error{Error: "not found"})
			return
		}
		json.NewEncoder(w).Encode(Watch{ID: r.PathValue("id"), Status: "active"})
	})
	mux.HandleFunc("PATCH /api/v1/watches/{id}", func(w http.ResponseWriter, r *http.Request) {
		checkAuth(r)
		if r.PathValue("id") == "missing" {
			w.WriteHeader(http.StatusNotFound)
			json.NewEncoder(w).Encode(Error{Error: "not found"})
			return
		}
		var patch WatchPatch
		if err := json.NewDecoder(r.Body).Decode(&patch); err != nil {
			t.Errorf("decode UpdateWatch: %v", err)
		}
		json.NewEncoder(w).Encode(Watch{ID: r.PathValue("id"), Status: "active", Spec: WatchSpec{Interval: patch.Interval}})
	})
	mux.HandleFunc("DELETE /api/v1/watches/{id}", func(w http.ResponseWriter, r *http.Request) {
		checkAuth(r)
		if r.PathValue("id") != "w_del" {
			w.WriteHeader(http.StatusNotFound)
			json.NewEncoder(w).Encode(Error{Error: "not found"})
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("GET /api/v1/events", func(w http.ResponseWriter, r *http.Request) {
		checkAuth(r)
		q := r.URL.Query()
		json.NewEncoder(w).Encode([]Event{{ID: 7, Subject: q.Get("subject"), Summary: "limit=" + q.Get("limit")}})
	})
	mux.HandleFunc("GET /api/v1/routes", func(w http.ResponseWriter, r *http.Request) {
		checkAuth(r)
		json.NewEncoder(w).Encode([]Route{{Name: "alerts", Path: "/hooks/alerts", Deliveries: 4}})
	})
	mux.HandleFunc("GET /api/v1/outbox", func(w http.ResponseWriter, r *http.Request) {
		checkAuth(r)
		q := r.URL.Query()
		json.NewEncoder(w).Encode([]OutboxRow{{ID: 42, Status: q.Get("status"), Summary: "limit=" + q.Get("limit")}})
	})
	mux.HandleFunc("POST /api/v1/outbox/{id}/retry", func(w http.ResponseWriter, r *http.Request) {
		checkAuth(r)
		if r.PathValue("id") != "42" {
			w.WriteHeader(http.StatusNotFound)
			json.NewEncoder(w).Encode(Error{Error: "not found"})
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("GET /api/v1/status", func(w http.ResponseWriter, r *http.Request) {
		checkAuth(r)
		rem := 4200
		used := 800
		json.NewEncoder(w).Encode(Status{
			Version: "1.2.3", Routes: 2, Events: 9,
			RateLimit: RateLimitHealth{Paused: false, Limit: 5000, Remaining: &rem, Used: &used},
		})
	})

	srv := httptest.NewServer(mux)
	defer srv.Close()
	c := NewClient(srv.URL, "secret-tok", "")
	ctx := context.Background()

	added, err := c.AddWatch(ctx, WatchSpec{Kind: "github.pr", Ref: "acme/app#1", Target: "bot"}, AddWatchOptions{})
	if err != nil || added.ID != "w_abc" || added.Subject != "github.pr:acme/app#1" || gotAddWatchQuery != "" {
		t.Fatalf("AddWatch = %+v (query %q), %v", added, gotAddWatchQuery, err)
	}
	addedNoVerify, err := c.AddWatch(ctx, WatchSpec{Kind: "github.pr", Ref: "acme/app#2", Target: "bot"}, AddWatchOptions{NoVerify: true})
	if err != nil || addedNoVerify.ID != "w_abc" || gotAddWatchQuery != "no_verify=true" {
		t.Fatalf("AddWatch(NoVerify) = %+v (query %q), %v", addedNoVerify, gotAddWatchQuery, err)
	}

	ws, err := c.WatchesFiltered(ctx, WatchListOptions{})
	if err != nil || len(ws) != 2 || ws[0].ID != "w_1" {
		t.Fatalf("WatchesFiltered({}) = %+v, %v", ws, err)
	}
	byRef, err := c.WatchesFiltered(ctx, WatchListOptions{Ref: "job-9"})
	if err != nil || len(byRef) != 1 || byRef[0].Ref != "job-9" {
		t.Fatalf("WatchesFiltered(ref) = %+v, %v", byRef, err)
	}
	byStatus, err := c.WatchesFiltered(ctx, WatchListOptions{Ref: "job-9", Status: "active"})
	if err != nil || len(byStatus) != 1 || byStatus[0].Ref != "job-9" || byStatus[0].Status != "active" {
		t.Fatalf("WatchesFiltered(ref, status) = %+v, %v", byStatus, err)
	}
	cancelled, err := c.DeleteWatchByRef(ctx, "job-9")
	if err != nil || cancelled.Ref != "job-9" || cancelled.Cancelled != 2 || len(cancelled.IDs) != 2 {
		t.Fatalf("DeleteWatchByRef = %+v, %v", cancelled, err)
	}

	got, err := c.Watch(ctx, "w/special")
	if err != nil || got.ID != "w/special" || gotWatchEscapedPath != "/api/v1/watches/w%2Fspecial" {
		t.Fatalf("Watch(escaped) = %+v (wire path %q), %v", got, gotWatchEscapedPath, err)
	}
	if _, err := c.Watch(ctx, "missing"); !IsNotFound(err) {
		t.Fatalf("Watch(missing): err = %v, want IsNotFound", err)
	}

	patched, err := c.UpdateWatch(ctx, "w_1", WatchPatch{Interval: "1h"})
	if err != nil || patched.ID != "w_1" || patched.Spec.Interval != "1h" {
		t.Fatalf("UpdateWatch = %+v, %v", patched, err)
	}
	if _, err := c.UpdateWatch(ctx, "missing", WatchPatch{Interval: "1h"}); !IsNotFound(err) {
		t.Fatalf("UpdateWatch(missing): err = %v, want IsNotFound", err)
	}

	if err := c.DeleteWatch(ctx, "w_del"); err != nil {
		t.Fatalf("DeleteWatch: %v", err)
	}
	if err := c.DeleteWatch(ctx, "nope"); !IsNotFound(err) {
		t.Fatalf("DeleteWatch(nope): err = %v, want IsNotFound", err)
	}

	evs, _, err := c.EventsPage(ctx, "github.pr:acme/app#1", Page{Limit: 25})
	if err != nil || len(evs) != 1 || evs[0].Subject != "github.pr:acme/app#1" || evs[0].Summary != "limit=25" {
		t.Fatalf("Events = %+v, %v", evs, err)
	}
	evsDefault, _, err := c.EventsPage(ctx, "", Page{})
	if err != nil || len(evsDefault) != 1 || evsDefault[0].Subject != "" || evsDefault[0].Summary != "limit=" {
		t.Fatalf("Events(default) = %+v, %v", evsDefault, err)
	}

	rs, err := c.Routes(ctx)
	if err != nil || len(rs) != 1 || rs[0].Name != "alerts" || rs[0].Deliveries != 4 {
		t.Fatalf("Routes = %+v, %v", rs, err)
	}

	rows, _, err := c.OutboxPage(ctx, "dead", Page{Limit: 10})
	if err != nil || len(rows) != 1 || rows[0].Status != "dead" || rows[0].Summary != "limit=10" {
		t.Fatalf("Outbox = %+v, %v", rows, err)
	}
	rowsDefault, _, err := c.OutboxPage(ctx, "", Page{})
	if err != nil || len(rowsDefault) != 1 || rowsDefault[0].Status != "" || rowsDefault[0].Summary != "limit=" {
		t.Fatalf("Outbox(default) = %+v, %v", rowsDefault, err)
	}

	if err := c.RetryOutbox(ctx, 42); err != nil {
		t.Fatalf("RetryOutbox(42): %v", err)
	}
	if err := c.RetryOutbox(ctx, 99); !IsNotFound(err) {
		t.Fatalf("RetryOutbox(99): err = %v, want IsNotFound", err)
	}

	st, err := c.Status(ctx)
	if err != nil || st.Version != "1.2.3" || st.Routes != 2 || st.Events != 9 ||
		st.RateLimit.Limit != 5000 || st.RateLimit.Remaining == nil || *st.RateLimit.Remaining != 4200 || st.RateLimit.Used == nil || *st.RateLimit.Used != 800 {
		t.Fatalf("Status = %+v, %v", st, err)
	}
}

func TestClientErrorHandling(t *testing.T) {
	cases := []struct {
		name        string
		status      int
		contentType string
		body        string
		wantMessage string
	}{
		{
			name:        "json error body",
			status:      http.StatusBadRequest,
			contentType: "application/json",
			body:        `{"error":"bad field"}`,
			wantMessage: "bad field",
		},
		{
			name:        "plain text non-json error falls back to http status",
			status:      http.StatusBadGateway,
			contentType: "text/plain",
			body:        "upstream unavailable",
			wantMessage: "502 Bad Gateway",
		},
		{
			name:        "html proxy error falls back to http status",
			status:      http.StatusServiceUnavailable,
			contentType: "text/html",
			body:        "<html><body>503 Service Unavailable</body></html>",
			wantMessage: "503 Service Unavailable",
		},
		{
			name:        "json object with empty error field falls back to http status",
			status:      http.StatusInternalServerError,
			contentType: "application/json",
			body:        `{}`,
			wantMessage: "500 Internal Server Error",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", tc.contentType)
				w.WriteHeader(tc.status)
				io.WriteString(w, tc.body)
			}))
			defer srv.Close()

			c := NewClient(srv.URL, "", "")
			_, err := c.Status(context.Background())
			var apiErr *APIError
			if !errors.As(err, &apiErr) {
				t.Fatalf("err = %v, want *APIError", err)
			}
			if apiErr.Code != tc.status || !strings.Contains(apiErr.Message, tc.wantMessage) {
				t.Fatalf("APIError = {Code:%d Message:%q}, want Code=%d Message containing %q",
					apiErr.Code, apiErr.Message, tc.status, tc.wantMessage)
			}
		})
	}
}
