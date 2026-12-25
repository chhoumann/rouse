package transition

import (
	"encoding/json"
	"math"
	"reflect"
	"strings"
	"testing"
	"time"
)

var t0 = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

func ptr(s string) *string { return &s }

func comment(id int, author, body string) map[string]any {
	return map[string]any{"id": json.Number(itoa(id)), "author": author, "body": body}
}

func itoa(i int) string { b, _ := json.Marshal(i); return string(b) }

var prPolicyCfg = PolicyConfig{
	Noisy:         []string{"comments"},
	MaxNoisyWakes: new(2),
	Ignore: []Filter{{Field: "comments", Match: Match{
		"author": {Regex: `\[bot\]$`},
		"body":   {Regex: `(?i)review (triggered|in progress)`},
	}}},
	AutoComplete: Match{"state": {In: []string{"merged", "closed"}}},
}

func mustCompile(t testing.TB, cfg PolicyConfig) Policy {
	t.Helper()
	p, err := Compile(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

var prPolicy = func() Policy {
	p, err := Compile(prPolicyCfg)
	if err != nil {
		panic(err)
	}
	return p
}()

func pr(state, head string, comments ...any) Observation {
	if comments == nil {
		comments = []any{}
	}
	return Observation{"state": state, "head_sha": head, "comments": comments}
}

func step(t *testing.T, snap Snapshot, obs Observation, p Policy, at time.Time) (Snapshot, *Transition) {
	t.Helper()
	next, tr, err := Evaluate(snap, obs, p, at)
	if err != nil {
		t.Fatal(err)
	}
	return next, tr
}

func TestBaselineIsSilentUnlessEmitInitial(t *testing.T) {
	snap, tr := step(t, Snapshot{}, pr("open", "a"), prPolicy, t0)
	if tr != nil {
		t.Fatalf("first poll woke: %+v", tr)
	}
	if snap.Fingerprint == "" {
		t.Fatal("first poll stored no baseline")
	}

	cfg := prPolicyCfg
	cfg.EmitInitial = true
	_, tr = step(t, Snapshot{}, pr("open", "a"), mustCompile(t, cfg), t0)
	if tr == nil || tr.Kind != Initial {
		t.Fatalf("emit_initial: got %+v, want an initial transition", tr)
	}
}

func TestUnchangedObservationNeverWakes(t *testing.T) {
	snap, _ := step(t, Snapshot{}, pr("open", "a"), prPolicy, t0)
	for i := range 5 {
		next, tr := step(t, snap, pr("open", "a"), prPolicy, t0.Add(time.Duration(i)*time.Minute))
		if tr != nil {
			t.Fatalf("poll %d woke on unchanged state: %+v", i, tr)
		}
		if !reflect.DeepEqual(next, snap) {
			t.Fatalf("poll %d changed the snapshot on unchanged state", i)
		}
	}
}

func TestCommentStormIsCappedAndNewHeadResetsBudget(t *testing.T) {
	snap, _ := step(t, Snapshot{}, pr("open", "a"), prPolicy, t0)
	var comments []any
	var wakes []Kind
	for i := range 5 {
		comments = append(comments, comment(i, "alice", "nit"))
		var tr *Transition
		snap, tr = step(t, snap, pr("open", "a", comments...), prPolicy, t0)
		if tr != nil {
			wakes = append(wakes, tr.Kind)
		}
	}
	if want := []Kind{Noisy, Noisy}; !reflect.DeepEqual(wakes, want) {
		t.Fatalf("comment storm wakes = %v, want %v", wakes, want)
	}
	if len(snap.Fields["comments"].([]any)) != 5 {
		t.Fatal("capped comments were not stored silently")
	}

	snap, tr := step(t, snap, pr("open", "b", comments...), prPolicy, t0)
	if tr == nil || tr.Kind != Substantive || !reflect.DeepEqual(tr.Changed, []string{"head_sha"}) {
		t.Fatalf("new head: got %+v, want substantive head_sha change", tr)
	}
	if tr.Before["head_sha"] != "a" || snap.NoisyWakes != 0 {
		t.Fatalf("new head: before=%v noisy_wakes=%d", tr.Before["head_sha"], snap.NoisyWakes)
	}
	comments = append(comments, comment(9, "alice", "one more"))
	if _, tr = step(t, snap, pr("open", "b", comments...), prPolicy, t0); tr == nil || tr.Kind != Noisy {
		t.Fatalf("after reset: got %+v, want a noisy wake", tr)
	}
}

func TestIgnoredItemsNeverChangeTheFingerprint(t *testing.T) {
	snap, _ := step(t, Snapshot{}, pr("open", "a", comment(1, "alice", "lgtm")), prPolicy, t0)
	ack := comment(2, "coderabbitai[bot]", "Review triggered.")
	next, tr := step(t, snap, pr("open", "a", comment(1, "alice", "lgtm"), ack), prPolicy, t0)
	if tr != nil || next.Fingerprint != snap.Fingerprint {
		t.Fatalf("bot ack changed state: transition=%+v", tr)
	}
	human := comment(3, "bob", "Review triggered by me, by hand")
	if _, tr = step(t, snap, pr("open", "a", comment(1, "alice", "lgtm"), human), prPolicy, t0); tr == nil {
		t.Fatal("a human comment matching only the body pattern was dropped")
	}
}

// A filter on a map field sees each entry as {"key": k, "value": v}, so one
// match syntax drops entries by name, by state, or by a path into the value.
func TestIgnoreDropsMapEntries(t *testing.T) {
	obs := Observation{
		"checks":   map[string]any{"workflow:Clean obsolete PR work": "startup_failure", "lint": "success", "docs": "skipped"},
		"services": map[string]any{"api": map[string]any{"status": "up"}, "canary": map[string]any{"status": "flapping"}},
		"comments": []any{comment(1, "alice", "hi")},
	}
	for name, tc := range map[string]struct {
		filter Filter
		want   map[string]any
	}{
		"key regex": {
			Filter{Field: "checks", Match: Match{"key": {Regex: "^workflow:Clean obsolete"}}},
			map[string]any{"lint": "success", "docs": "skipped"},
		},
		"key equals": {
			Filter{Field: "checks", Match: Match{"key": {Equals: ptr("lint")}}},
			map[string]any{"workflow:Clean obsolete PR work": "startup_failure", "docs": "skipped"},
		},
		"value in": {
			Filter{Field: "checks", Match: Match{"value": {In: []string{"skipped", "startup_failure"}}}},
			map[string]any{"lint": "success"},
		},
		"key and value": {
			Filter{Field: "checks", Match: Match{"key": {Regex: "^[a-z]+$"}, "value": {Equals: ptr("skipped")}}},
			map[string]any{"workflow:Clean obsolete PR work": "startup_failure", "lint": "success"},
		},
		"path into the value": {
			Filter{Field: "services", Match: Match{"value.status": {Equals: ptr("flapping")}}},
			map[string]any{"api": map[string]any{"status": "up"}},
		},
	} {
		p := mustCompile(t, PolicyConfig{Ignore: []Filter{tc.filter}})
		got := p.Filter(obs)
		if !reflect.DeepEqual(got[tc.filter.Field], tc.want) {
			t.Errorf("%s: %s = %v, want %v", name, tc.filter.Field, got[tc.filter.Field], tc.want)
		}
		for _, field := range []string{"checks", "services", "comments"} {
			if field != tc.filter.Field && !reflect.DeepEqual(got[field], obs[field]) {
				t.Errorf("%s: %s changed to %v", name, field, got[field])
			}
		}
		if !reflect.DeepEqual(p.Filter(got), got) {
			t.Errorf("%s: filtering again dropped more", name)
		}
	}
	if len(obs["checks"].(map[string]any)) != 3 {
		t.Fatal("Filter changed the observation it was given")
	}
}

func TestCooldownSpacesNoisyWakes(t *testing.T) {
	p := mustCompile(t, PolicyConfig{Noisy: []string{"n"}, MaxNoisyWakes: new(10), Cooldown: time.Minute})
	snap, _ := step(t, Snapshot{}, Observation{"n": 0}, p, t0)
	snap, tr := step(t, snap, Observation{"n": 1}, p, t0)
	if tr == nil {
		t.Fatal("first noisy change did not wake")
	}
	snap, tr = step(t, snap, Observation{"n": 2}, p, t0.Add(30*time.Second))
	if tr != nil {
		t.Fatal("noisy change inside cooldown woke")
	}
	if _, tr = step(t, snap, Observation{"n": 3}, p, t0.Add(61*time.Second)); tr == nil || tr.NoisyWakes != 2 {
		t.Fatalf("noisy change after cooldown: got %+v, want wake number 2", tr)
	}
}

func TestAlertLifecycle(t *testing.T) {
	p := mustCompile(t, PolicyConfig{
		Noisy:       []string{"reminder"},
		EmitInitial: true,
		EmitWhen:    Match{"status": {In: []string{"firing", "resolved"}}},
		SuppressWhen: Match{
			"status":      {Equals: ptr("resolved")},
			"prev.status": {In: []string{"ok", ""}},
		},
		MaxNoisyWakes: new(0),
	})
	var snap Snapshot
	var got []string
	for _, obs := range []Observation{
		{"status": "ok", "reminder": 0},
		{"status": "firing", "reminder": 0},
		{"status": "firing", "reminder": 1},
		{"status": "firing", "reminder": 1},
		{"status": "resolved", "reminder": 0},
	} {
		var tr *Transition
		snap, tr = step(t, snap, obs, p, t0)
		if tr != nil {
			got = append(got, string(tr.Kind)+":"+String(tr.State["status"]))
		}
	}
	want := []string{"substantive:firing", "substantive:resolved"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("alert wakes = %v, want %v", got, want)
	}
}

func TestAutoCompleteEmitsTerminalTransitionThenStops(t *testing.T) {
	snap, _ := step(t, Snapshot{}, pr("open", "a"), prPolicy, t0)
	snap, tr := step(t, snap, pr("merged", "a"), prPolicy, t0)
	if tr == nil || !tr.Completed || !snap.Completed {
		t.Fatalf("merge: got %+v, completed=%v", tr, snap.Completed)
	}
	if got := Summary("acme/app#7", *tr); got != "acme/app#7: state open -> merged (completed)" {
		t.Fatalf("summary = %q", got)
	}
	if _, tr = step(t, snap, pr("open", "c"), prPolicy, t0); tr != nil {
		t.Fatal("a completed subject woke again")
	}
}

func TestCompileRejectsBadPolicies(t *testing.T) {
	for name, cfg := range map[string]PolicyConfig{
		"negative cap":            {MaxNoisyWakes: new(-1)},
		"negative cooldown":       {Cooldown: -time.Second},
		"both noisy and quiet":    {Noisy: []string{"x"}, Quiet: []string{"x"}},
		"bad emit_when regex":     {EmitWhen: Match{"s": {Regex: "("}}},
		"bad suppress_when regex": {SuppressWhen: Match{"s": {Regex: "[unclosed"}}},
		"bad auto_complete regex": {AutoComplete: Match{"s": {Regex: "*bad"}}},
		"bad ignore regex":        {Ignore: []Filter{{Field: "comments", Match: Match{"body": {Regex: "("}}}}},
		"empty cond":              {AutoComplete: Match{"s": {}}},
		"filter missing":          {Ignore: []Filter{{Field: "comments"}}},
	} {
		if _, err := Compile(cfg); err == nil {
			t.Errorf("%s: Compile accepted it", name)
		}
	}
	if _, err := Compile(prPolicyCfg); err != nil {
		t.Fatalf("valid policy rejected: %v", err)
	}
}

func TestEvaluateRejectsUncompiledPolicy(t *testing.T) {
	if _, _, err := Evaluate(Snapshot{}, Observation{"s": "open"}, Policy{}, t0); err == nil {
		t.Fatal("Evaluate accepted an uncompiled zero-value Policy")
	}
}

func TestCanonicalIsKeyOrderIndependent(t *testing.T) {
	var a, b any
	if err := Decode([]byte(`{"b":1,"a":{"y":[1,2],"x":"<&>"}}`), &a); err != nil {
		t.Fatal(err)
	}
	if err := Decode([]byte(`{"a":{"x":"<&>","y":[1,2]},"b":1}`), &b); err != nil {
		t.Fatal(err)
	}
	if fingerprint(t, a) != fingerprint(t, b) {
		t.Fatal("same document in another key order fingerprints differently")
	}
	got, _ := Canonical(a)
	if string(got) != `{"a":{"x":"<&>","y":[1,2]},"b":1}` {
		t.Fatalf("canonical = %s", got)
	}
}

func TestLookup(t *testing.T) {
	var doc any
	_ = Decode([]byte(`{"alerts":[{"labels":{"severity":"page"}}],"n":3}`), &doc)
	if v, ok := Lookup(doc, "alerts.0.labels.severity"); !ok || v != "page" {
		t.Fatalf("got %v %v", v, ok)
	}
	if _, ok := Lookup(doc, "alerts.1.labels"); ok {
		t.Fatal("out of range index resolved")
	}
	if String(must(Lookup(doc, "n"))) != "3" {
		t.Fatal("number did not render as 3")
	}
}

func must(v any, _ bool) any { return v }

func fingerprint(t *testing.T, v any) string {
	t.Helper()
	fp, err := Fingerprint(v)
	if err != nil {
		t.Fatal(err)
	}
	return fp
}

func TestBaselineThatIsAlreadyTerminalWakes(t *testing.T) {
	snap, tr := step(t, Snapshot{}, pr("merged", "a"), prPolicy, t0)
	if tr == nil || tr.Kind != Initial || !tr.Completed || !snap.Completed {
		t.Fatalf("a subject already terminal on its first poll completed silently: transition=%+v completed=%v", tr, snap.Completed)
	}
	if got := Summary("acme/app#7", *tr); got != "acme/app#7: first observation (completed)" {
		t.Fatalf("summary = %q", got)
	}
	gatedCfg := prPolicyCfg
	gatedCfg.EmitWhen = Match{"state": {Equals: ptr("open")}}
	if _, tr = step(t, Snapshot{}, pr("merged", "a"), mustCompile(t, gatedCfg), t0); tr != nil {
		t.Fatal("emit_when did not gate the terminal baseline wake")
	}
}

func TestQuietFieldsNeverWakeAlone(t *testing.T) {
	p := mustCompile(t, PolicyConfig{Noisy: []string{"comments"}, Quiet: []string{"checks"}, MaxNoisyWakes: new(1)})
	obs := func(rollup string, checks map[string]any, comments ...any) Observation {
		if comments == nil {
			comments = []any{}
		}
		return Observation{"checks_state": rollup, "checks": checks, "comments": comments}
	}
	snap, _ := step(t, Snapshot{}, obs("pending", map[string]any{"a": "pending", "b": "pending"}), p, t0)
	snap, tr := step(t, snap, obs("pending", map[string]any{"a": "success", "b": "pending"}), p, t0)
	if tr != nil {
		t.Fatalf("one check finishing while the rollup stayed pending woke: %+v", tr)
	}
	if snap.NoisyWakes != 0 || String(snap.Fields["checks"]) != `{"a":"success","b":"pending"}` {
		t.Fatalf("quiet change was not stored silently: %+v", snap)
	}
	snap, tr = step(t, snap, obs("pending", map[string]any{"a": "success", "b": "pending"}, comment(1, "alice", "hi")), p, t0)
	if tr == nil || tr.Kind != Noisy || tr.NoisyWakes != 1 {
		t.Fatalf("the first comment after quiet changes did not get the noisy budget: %+v", tr)
	}
	_, tr = step(t, snap, obs("failure", map[string]any{"a": "success", "b": "failure"}, comment(1, "alice", "hi")), p, t0)
	if tr == nil || tr.Kind != Substantive || !reflect.DeepEqual(tr.Changed, []string{"checks", "checks_state"}) {
		t.Fatalf("rollup change: got %+v, want a substantive wake carrying the checks", tr)
	}
	if _, err := Compile(PolicyConfig{Noisy: []string{"x"}, Quiet: []string{"x"}}); err == nil {
		t.Fatal("a field both noisy and quiet was accepted")
	}
}

// The change that completes a subject wakes even when it touches only quiet
// fields, or noisy ones past their budget.
func TestCompletionAlwaysWakes(t *testing.T) {
	for _, field := range []string{"q", "n"} {
		cfg := PolicyConfig{Noisy: []string{"n"}, Quiet: []string{"q"}, AutoComplete: Match{field: {Equals: ptr("1")}}}
		p := mustCompile(t, cfg)
		base, _ := step(t, Snapshot{}, Observation{"s": "a", "n": 0, "q": 0}, p, t0)
		done := Observation{"s": "a", "n": 0, "q": 0}
		done[field] = 1
		snap, tr := step(t, base, done, p, t0)
		if !snap.Completed || tr == nil || tr.Kind != Substantive || !tr.Completed {
			t.Errorf("a change to %s alone that completes: completed=%v transition=%+v, want a substantive completed wake", field, snap.Completed, tr)
		}
		cfg.SuppressWhen = Match{field: {Equals: ptr("1")}}
		if snap, tr := step(t, base, done, mustCompile(t, cfg), t0); !snap.Completed || tr != nil {
			t.Errorf("suppress_when did not gate the completion wake on %s: completed=%v transition=%+v", field, snap.Completed, tr)
		}
	}
}

func TestNumbersCompareByValue(t *testing.T) {
	decode := func(s string) any {
		var v any
		if err := Decode([]byte(s), &v); err != nil {
			t.Fatal(err)
		}
		return v
	}
	for _, same := range [][]string{
		{"1", "1.0", "1e0", "10e-1", "0.1e1", "1.000"},
		{"0", "-0", "0.0", "0e5"},
		{"97.2", "97.20", "9.72e1"},
		{"1e21", "1000000000000000000000"},
		{"0.0000001", "1e-7"},
	} {
		want := fingerprint(t, decode(same[0]))
		for _, s := range same[1:] {
			if got := fingerprint(t, decode(s)); got != want {
				t.Errorf("%s and %s fingerprint differently", same[0], s)
			}
		}
	}
	if fingerprint(t, decode("12345678901234567890")) == fingerprint(t, decode("12345678901234567891")) {
		t.Fatal("large integer IDs collapsed: precision lost")
	}
	if got := String(decode("1.50")); got != "1.5" {
		t.Fatalf("String(1.50) = %q", got)
	}
	for _, tc := range []struct {
		f    float64
		want string
	}{
		{1.0, "1"},
		{math.Copysign(0, -1), "0"},
		{1.5, "1.5"},
		{1e-5, "0.00001"},
		{1e-7, "1e-7"},
		{1e20, "100000000000000000000"},
		{1e21, "1e+21"},
		{math.NaN(), "NaN"},
		{math.Inf(1), "+Inf"},
		{math.Inf(-1), "-Inf"},
	} {
		if got := String(tc.f); got != tc.want {
			t.Errorf("String(%v) = %q, want %q", tc.f, got, tc.want)
		}
		if !math.IsNaN(tc.f) && !math.IsInf(tc.f, 0) {
			if gotNum := String(decode(tc.want)); gotNum != tc.want {
				t.Errorf("String(json.Number(%q)) = %q, want %q", tc.want, gotNum, tc.want)
			}
		}
	}

	p := mustCompile(t, PolicyConfig{EmitInitial: true})
	snap, _ := step(t, Snapshot{}, Observation{"v": decode("1")}, p, t0)
	if _, tr := step(t, snap, Observation{"v": decode("1.0")}, p, t0); tr != nil {
		t.Fatalf("1 -> 1.0 woke: %+v", tr)
	}
}

func TestEvaluateRejectsNonJSONValues(t *testing.T) {
	if _, _, err := Evaluate(Snapshot{}, Observation{"c": make(chan int)}, mustCompile(t, PolicyConfig{}), t0); err == nil {
		t.Fatal("a channel in an observation was accepted")
	}
}

func TestObservationNumbersCompareByValue(t *testing.T) {
	one, oneDot := Observation{"v": json.Number("1")}, Observation{"v": json.Number("1.0")}
	if fingerprint(t, one) != fingerprint(t, oneDot) {
		t.Fatal("Observation 1 and 1.0 fingerprint differently")
	}

	p := mustCompile(t, PolicyConfig{
		Ignore:       []Filter{{Field: "checks", Match: Match{"value": {Equals: ptr("skipped")}}}},
		AutoComplete: Match{"prev.v": {Equals: ptr("1")}},
	})
	if fingerprint(t, p.Filter(one)) != fingerprint(t, p.Filter(oneDot)) {
		t.Fatal("filtered Observation 1 and 1.0 fingerprint differently")
	}
	snap, _ := step(t, Snapshot{}, one, p, t0)
	next, tr := step(t, snap, oneDot, p, t0)
	if tr != nil || next.Completed || next.Fingerprint != snap.Fingerprint {
		t.Fatalf("1 -> 1.0 changed the watch: transition %+v, completed %v", tr, next.Completed)
	}
}

// A map change names the keys it added, removed or changed, so an agent
// woken by "issues changed" knows which issue without reading the state.
func TestSummaryNamesChangedMapKeys(t *testing.T) {
	issue := func(title string) map[string]any { return map[string]any{"title": title} }
	for want, tr := range map[string]Transition{
		"acme/app: issues changed (~#1, -#2, +#4), state open -> closed": {
			Kind:    Substantive,
			Changed: []string{"issues", "state"},
			Before:  map[string]any{"issues": map[string]any{"#1": issue("a"), "#2": issue("b"), "#3": issue("c")}, "state": "open"},
			State:   map[string]any{"issues": map[string]any{"#1": issue("a!"), "#3": issue("c"), "#4": issue("d")}, "state": "closed"},
		},
		"acme/app: checks changed (+a, +b, +c, +d, +e, +f)": {
			Kind:    Substantive,
			Changed: []string{"checks"},
			State:   map[string]any{"checks": map[string]any{"a": "pending", "b": "pending", "c": "pending", "d": "pending", "e": "pending", "f": "pending"}},
		},
		"acme/app: checks changed (~lint), comments changed (noisy wake 1)": {
			Kind:       Noisy,
			NoisyWakes: 1,
			Changed:    []string{"checks", "comments"},
			Before:     map[string]any{"checks": map[string]any{"lint": "pending", "n": json.Number("1")}, "comments": []any{}},
			State:      map[string]any{"checks": map[string]any{"lint": "success", "n": json.Number("1.0")}, "comments": []any{comment(1, "a", "b")}},
		},
	} {
		if got := Summary("acme/app", tr); got != want {
			t.Errorf("summary = %q\nwant      %q", got, want)
		}
	}
}

// A summary stays one line, and fits an environment variable, whatever
// control characters a map key or value holds.
func TestSummaryEscapesControlCharacters(t *testing.T) {
	tr := Transition{
		Kind:    Substantive,
		Changed: []string{"keys", "note"},
		Before:  map[string]any{"note": "a"},
		State:   map[string]any{"keys": map[string]any{"a\nb": "1", "c\x00": "2"}, "note": "x\r\ny"},
	}
	want := `acme/app: keys changed (+a\nb, +c\x00), note a -> x\r\ny`
	if got := Summary("acme/app", tr); got != want {
		t.Fatalf("summary = %q\nwant      %q", got, want)
	}
}

// A nil list or map fingerprints as the null the store writes for it, so
// after a round trip through the store it never reads as changed.
func TestNilListsMatchTheirStoredForm(t *testing.T) {
	obs := func(s string) Observation {
		return Observation{"s": s, "list": []any(nil), "map": map[string]any(nil)}
	}
	empty := mustCompile(t, PolicyConfig{})
	snap, _ := step(t, Snapshot{}, obs("a"), empty, t0)
	raw, err := Canonical(snap)
	if err != nil {
		t.Fatal(err)
	}
	var stored Snapshot
	if err := Decode(raw, &stored); err != nil {
		t.Fatal(err)
	}
	if _, tr := step(t, stored, obs("b"), empty, t0); tr == nil || !reflect.DeepEqual(tr.Changed, []string{"s"}) {
		t.Fatalf("after a round trip through the store: %+v, want only s changed", tr)
	}
}

func TestCompareMatchesEvaluateOnFilteredInputWithoutRefiltering(t *testing.T) {
	p := prPolicy
	raw := pr("open", "a", comment(1, "alice", "lgtm"), comment(2, "coderabbitai[bot]", "Review triggered."))
	evalSnap, evalTr, err := Evaluate(Snapshot{}, raw, p, t0)
	if err != nil {
		t.Fatal(err)
	}
	cmpSnap, cmpTr, err := Compare(Snapshot{}, p.Filter(raw), p, t0)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(evalSnap, cmpSnap) || !reflect.DeepEqual(evalTr, cmpTr) {
		t.Fatalf("Compare(Filter(raw)) != Evaluate(raw):\nCompare:  %+v %+v\nEvaluate: %+v %+v", cmpSnap, cmpTr, evalSnap, evalTr)
	}
	// Passing unfiltered input directly to Compare must not filter it.
	unfilteredSnap, _, err := Compare(Snapshot{}, raw, p, t0)
	if err != nil {
		t.Fatal(err)
	}
	if len(unfilteredSnap.Fields["comments"].([]any)) != 2 {
		t.Fatalf("Compare ran policy.Filter: got %d comments, want 2", len(unfilteredSnap.Fields["comments"].([]any)))
	}
	if _, _, err := Compare(Snapshot{}, raw, Policy{}, t0); err == nil {
		t.Fatal("Compare accepted an uncompiled zero-value Policy")
	}
}

func TestErrorTransitionSummary(t *testing.T) {
	tr := Transition{
		Kind:  Error,
		State: map[string]any{},
		Error: "GET https://api.github.com/repos/acme/app/pulls/7: 404 Not Found\nextra",
		At:    t0,
	}
	want := `github.pr:acme/app#7: poll error: GET https://api.github.com/repos/acme/app/pulls/7: 404 Not Found\nextra`
	if got := Summary("github.pr:acme/app#7", tr); got != want {
		t.Fatalf("summary = %q\nwant      %q", got, want)
	}
}

func TestExpiredTransitionSummary(t *testing.T) {
	tr := Transition{
		Kind:  Expired,
		State: map[string]any{"status": "pending"},
		At:    t0,
	}
	want := "http.json:https://example.com/job: watch expired"
	if got := Summary("http.json:https://example.com/job", tr); got != want {
		t.Fatalf("summary = %q, want %q", got, want)
	}
}

func repoComment(id int, kind string, number int, author, body string) map[string]any {
	return map[string]any{
		"id":         json.Number(itoa(id)),
		"kind":       kind,
		"number":     json.Number(itoa(number)),
		"author":     author,
		"body":       body,
		"created_at": "2026-12-20T10:00:00Z",
	}
}

func TestSummaryNamesChangedRepoCommentTargetsAndAuthors(t *testing.T) {
	prObj := func(sha string) map[string]any { return map[string]any{"head_sha": sha} }
	cases := map[string]struct {
		tr   Transition
		want string
	}{
		"incident comment on issue alongside unrelated PR update": {
			tr: Transition{
				Kind:    Substantive,
				Changed: []string{"comments", "prs"},
				Before: map[string]any{
					"comments": []any{repoComment(10, "comment", 2350, "alice", "earlier")},
					"prs":      map[string]any{"#2352": prObj("a1")},
				},
				State: map[string]any{
					"comments": []any{
						repoComment(11, "comment", 2351, "lai0602-real", "still broken"),
						repoComment(10, "comment", 2350, "alice", "earlier"),
					},
					"prs": map[string]any{"#2352": prObj("a2")},
				},
			},
			want: "github.repo:acme/app: comments changed (#2351 by lai0602-real), prs changed (~#2352)",
		},
		"multiple targets and bot vs human authors sorted deterministically": {
			tr: Transition{
				Kind:       Noisy,
				NoisyWakes: 1,
				Changed:    []string{"comments"},
				Before:     map[string]any{"comments": []any{}},
				State: map[string]any{
					"comments": []any{
						repoComment(21, "review_comment", 2352, "coderabbitai[bot]", "nit 1"),
						repoComment(22, "review_comment", 2352, "coderabbitai[bot]", "nit 2"),
						repoComment(23, "comment", 2351, "lai0602-real", "repro steps"),
						repoComment(24, "comment", 2351, "alice", "confirmed"),
					},
				},
			},
			want: "github.repo:acme/app: comments changed (#2351 by alice, #2351 by lai0602-real, #2352 by coderabbitai[bot]) (noisy wake 1)",
		},
		"duplicate burst on one target does not crowd out another target": {
			tr: Transition{
				Kind:       Noisy,
				NoisyWakes: 1,
				Changed:    []string{"comments"},
				Before:     map[string]any{"comments": []any{}},
				State: map[string]any{
					"comments": []any{
						repoComment(1, "review_comment", 2352, "coderabbitai[bot]", "c1"),
						repoComment(2, "review_comment", 2352, "coderabbitai[bot]", "c2"),
						repoComment(3, "review_comment", 2352, "coderabbitai[bot]", "c3"),
						repoComment(4, "review_comment", 2352, "coderabbitai[bot]", "c4"),
						repoComment(5, "review_comment", 2352, "coderabbitai[bot]", "c5"),
						repoComment(6, "comment", 2351, "lai0602-real", "human comment"),
					},
				},
			},
			want: "github.repo:acme/app: comments changed (#2351 by lai0602-real, #2352 by coderabbitai[bot]) (noisy wake 1)",
		},
		"bursty storm names every target": {
			tr: Transition{
				Kind:       Noisy,
				NoisyWakes: 1,
				Changed:    []string{"comments"},
				Before:     map[string]any{"comments": []any{}},
				State: map[string]any{
					"comments": []any{
						repoComment(6, "comment", 106, "frank", "hi"),
						repoComment(5, "comment", 105, "erin", "hi"),
						repoComment(4, "comment", 104, "dave", "hi"),
						repoComment(3, "comment", 103, "carol", "hi"),
						repoComment(2, "comment", 102, "bob", "hi"),
						repoComment(1, "comment", 101, "alice", "hi"),
					},
				},
			},
			want: "github.repo:acme/app: comments changed (#101 by alice, #102 by bob, #103 by carol, #104 by dave, #105 by erin, #106 by frank) (noisy wake 1)",
		},
		"sliding window eviction does not report evicted comment": {
			tr: Transition{
				Kind:       Noisy,
				NoisyWakes: 1,
				Changed:    []string{"comments"},
				Before: map[string]any{
					"comments": []any{
						repoComment(2, "comment", 10, "bob", "keep"),
						repoComment(1, "comment", 9, "alice", "evicted"),
					},
				},
				State: map[string]any{
					"comments": []any{
						repoComment(3, "comment", 2351, "lai0602-real", "new"),
						repoComment(2, "comment", 10, "bob", "keep"),
					},
				},
			},
			want: "github.repo:acme/app: comments changed (#2351 by lai0602-real) (noisy wake 1)",
		},
		"edited comment reports target and author": {
			tr: Transition{
				Kind:       Noisy,
				NoisyWakes: 1,
				Changed:    []string{"comments"},
				Before: map[string]any{
					"comments": []any{
						repoComment(10, "comment", 2351, "lai0602-real", "typo"),
						repoComment(9, "comment", 2350, "alice", "unchanged"),
					},
				},
				State: map[string]any{
					"comments": []any{
						repoComment(10, "comment", 2351, "lai0602-real", "fixed body"),
						repoComment(9, "comment", 2350, "alice", "unchanged"),
					},
				},
			},
			want: "github.repo:acme/app: comments changed (#2351 by lai0602-real) (noisy wake 1)",
		},
		"same numeric id across comment and review_comment stays distinct": {
			tr: Transition{
				Kind:       Noisy,
				NoisyWakes: 1,
				Changed:    []string{"comments"},
				Before: map[string]any{
					"comments": []any{repoComment(50, "comment", 100, "alice", "issue comment")},
				},
				State: map[string]any{
					"comments": []any{
						repoComment(50, "review_comment", 2352, "bob", "review comment"),
						repoComment(50, "comment", 100, "alice", "issue comment"),
					},
				},
			},
			want: "github.repo:acme/app: comments changed (#2352 by bob) (noisy wake 1)",
		},
		"removed only comment names target with minus prefix": {
			tr: Transition{
				Kind:       Noisy,
				NoisyWakes: 1,
				Changed:    []string{"comments"},
				Before: map[string]any{
					"comments": []any{repoComment(10, "comment", 2351, "bob", "old")},
				},
				State: map[string]any{"comments": []any{}},
			},
			want: "github.repo:acme/app: comments changed (-#2351 by bob) (noisy wake 1)",
		},
		"deleted author omits trailing by": {
			tr: Transition{
				Kind:       Noisy,
				NoisyWakes: 1,
				Changed:    []string{"comments"},
				Before:     map[string]any{"comments": []any{}},
				State: map[string]any{
					"comments": []any{repoComment(10, "comment", 2351, "", "ghost")},
				},
			},
			want: "github.repo:acme/app: comments changed (#2351) (noisy wake 1)",
		},
		"legacy or malformed before snapshot does not panic": {
			tr: Transition{
				Kind:       Noisy,
				NoisyWakes: 1,
				Changed:    []string{"comments"},
				Before: map[string]any{
					"comments": []any{"unexpected-string", map[string]any{"id": json.Number("1"), "author": "old"}},
				},
				State: map[string]any{
					"comments": []any{
						repoComment(11, "comment", 2351, "lai0602-real", "new"),
						map[string]any{"id": json.Number("1"), "author": "old"},
					},
				},
			},
			want: "github.repo:acme/app: comments changed (#2351 by lai0602-real) (noisy wake 1)",
		},
		"numeric sort puts #2 before #10": {
			tr: Transition{
				Kind:       Noisy,
				NoisyWakes: 1,
				Changed:    []string{"comments"},
				Before:     map[string]any{"comments": []any{}},
				State: map[string]any{
					"comments": []any{
						repoComment(1, "comment", 10, "alice", "a"),
						repoComment(2, "comment", 2, "bob", "b"),
					},
				},
			},
			want: "github.repo:acme/app: comments changed (#2 by bob, #10 by alice) (noisy wake 1)",
		},
		"control chars in author stay one line": {
			tr: Transition{
				Kind:       Noisy,
				NoisyWakes: 1,
				Changed:    []string{"comments"},
				Before:     map[string]any{"comments": []any{}},
				State: map[string]any{
					"comments": []any{repoComment(1, "comment", 2351, "evil\nuser", "hi")},
				},
			},
			want: `github.repo:acme/app: comments changed (#2351 by evil\nuser) (noisy wake 1)`,
		},
		"unhintable addition evicting old comment does not report eviction as removal": {
			tr: Transition{
				Kind:       Noisy,
				NoisyWakes: 1,
				Changed:    []string{"comments"},
				Before: map[string]any{
					"comments": []any{
						repoComment(2, "comment", 10, "bob", "keep"),
						repoComment(1, "comment", 9, "alice", "evicted"),
					},
				},
				State: map[string]any{
					"comments": []any{
						repoComment(3, "comment", 0, "carol", "missing url"),
						repoComment(2, "comment", 10, "bob", "keep"),
					},
				},
			},
			want: "github.repo:acme/app: comments changed (noisy wake 1)",
		},
		"non-string author object in generic list does not render raw JSON": {
			tr: Transition{
				Kind:    Substantive,
				Changed: []string{"items"},
				Before:  map[string]any{"items": []any{}},
				State: map[string]any{
					"items": []any{
						map[string]any{
							"id":     json.Number("1"),
							"number": json.Number("42"),
							"author": map[string]any{"name": "alice"},
						},
					},
				},
			},
			want: "github.repo:acme/app: items changed",
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			if got := Summary("github.repo:acme/app", tc.tr); got != tc.want {
				t.Fatalf("summary = %q\nwant      %q", got, tc.want)
			}
		})
	}
}

// Without a cap a noisy change always wakes, and a cap of 0 is one: it silences
// them all, as routes that carry live readings rely on.
func TestNoisyWakesAreCappedOnlyOnRequest(t *testing.T) {
	for _, tc := range []struct {
		name  string
		limit *int
		want  int
	}{{"omitted", nil, 20}, {"zero", new(0), 0}, {"three", new(3), 3}} {
		p := mustCompile(t, PolicyConfig{Noisy: []string{"n"}, MaxNoisyWakes: tc.limit})
		snap, _ := step(t, Snapshot{}, Observation{"s": "a", "n": 0}, p, t0)
		wakes := 0
		for n := range 20 {
			var tr *Transition
			if snap, tr = step(t, snap, Observation{"s": "a", "n": n + 1}, p, t0); tr != nil {
				wakes++
			}
		}
		if wakes != tc.want || snap.NoisyWakes != tc.want {
			t.Errorf("%s: %d of 20 noisy changes woke, counted %d, want %d", tc.name, wakes, snap.NoisyWakes, tc.want)
		}
	}
}

func TestSummaryIsNotCut(t *testing.T) {
	long := strings.Repeat("x", 100<<10)
	got := Summary("s", Transition{Kind: Substantive, Changed: []string{"m"}, Before: map[string]any{"m": "a"}, State: map[string]any{"m": long}})
	if want := "s: m a -> " + long; got != want {
		t.Fatalf("a summary of %d bytes came out as %d", len(want), len(got))
	}
}
