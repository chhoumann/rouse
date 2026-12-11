package transition

import (
	"encoding/json"
	"reflect"
	"testing"
	"time"
)

var t0 = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

func ptr(s string) *string { return &s }

func comment(id int, author, body string) map[string]any {
	return map[string]any{"id": json.Number(itoa(id)), "author": author, "body": body}
}

func itoa(i int) string { b, _ := json.Marshal(i); return string(b) }

// prPolicy is the policy a GitHub PR watch with a bot-ack filter would use.
var prPolicy = Policy{
	Noisy:         []string{"comments"},
	MaxNoisyWakes: 2,
	Ignore: []Filter{{Field: "comments", Match: Match{
		"author": {Regex: `\[bot\]$`},
		"body":   {Regex: `(?i)review (triggered|in progress)`},
	}}},
	AutoComplete: Match{"state": {In: []string{"merged", "closed"}}},
}

func pr(state, head string, comments ...any) Observation {
	if comments == nil {
		comments = []any{}
	}
	return Observation{"state": state, "head_sha": head, "comments": comments}
}

func step(t *testing.T, snap Snapshot, obs Observation, p Policy, at time.Time) (Snapshot, *Transition) {
	t.Helper()
	next, ts := Evaluate(snap, obs, p, at)
	if len(ts) > 1 {
		t.Fatalf("got %d transitions, want at most 1", len(ts))
	}
	if len(ts) == 1 {
		return next, &ts[0]
	}
	return next, nil
}

func TestBaselineIsSilentUnlessEmitInitial(t *testing.T) {
	snap, tr := step(t, Snapshot{}, pr("open", "a"), prPolicy, t0)
	if tr != nil {
		t.Fatalf("first poll woke: %+v", tr)
	}
	if snap.Fingerprint == "" {
		t.Fatal("first poll stored no baseline")
	}

	p := prPolicy
	p.EmitInitial = true
	_, tr = step(t, Snapshot{}, pr("open", "a"), p, t0)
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

func TestCooldownSpacesNoisyWakes(t *testing.T) {
	p := Policy{Noisy: []string{"n"}, MaxNoisyWakes: 10, Cooldown: time.Minute}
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

// An alert route: wake on firing and on resolution of something that fired,
// never on reminders.
func TestAlertLifecycle(t *testing.T) {
	p := Policy{
		Noisy:       []string{"reminder"},
		EmitInitial: true,
		EmitWhen:    Match{"status": {In: []string{"firing", "resolved"}}},
		SuppressWhen: Match{
			"status":      {Equals: ptr("resolved")},
			"prev.status": {In: []string{"ok", ""}},
		},
	}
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

func TestValidateRejectsBadPolicies(t *testing.T) {
	for name, p := range map[string]Policy{
		"negative cap":   {MaxNoisyWakes: -1},
		"bad regex":      {EmitWhen: Match{"s": {Regex: "("}}},
		"empty cond":     {AutoComplete: Match{"s": {}}},
		"filter missing": {Ignore: []Filter{{Field: "comments"}}},
	} {
		if p.Validate() == nil {
			t.Errorf("%s: Validate accepted it", name)
		}
	}
	if err := prPolicy.Validate(); err != nil {
		t.Fatalf("valid policy rejected: %v", err)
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
	if Fingerprint(a) != Fingerprint(b) {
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
