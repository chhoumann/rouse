// Package transition is rouse's pure transition engine. It compares a fresh
// observation of a subject with the stored snapshot and decides whether the
// change should wake anyone. It does no I/O and reads no clock.
package transition

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"slices"
	"time"
)

// Observation is one look at a subject: named fields holding JSON values.
type Observation map[string]any

// Snapshot is everything the engine remembers about a subject between
// evaluations. The zero Snapshot means no baseline yet.
type Snapshot struct {
	Fields        map[string]any `json:"fields,omitempty"`
	Fingerprint   string         `json:"fingerprint,omitempty"`
	NoisyWakes    int            `json:"noisy_wakes"`
	LastNoisyWake time.Time      `json:"last_noisy_wake,omitzero"`
	Completed     bool           `json:"completed,omitempty"`
}

// Kind classifies a transition.
type Kind string

const (
	// Initial is the first observation of a subject.
	Initial Kind = "initial"
	// Substantive means at least one substantive field changed.
	Substantive Kind = "substantive"
	// Noisy means only noisy fields changed.
	Noisy Kind = "noisy"
)

// Transition is an emitted state change: the wake.
type Transition struct {
	Kind        Kind           `json:"kind"`
	Changed     []string       `json:"changed,omitempty"`
	Before      map[string]any `json:"before,omitempty"`
	State       map[string]any `json:"state"`
	Fingerprint string         `json:"fingerprint"`
	NoisyWakes  int            `json:"noisy_wakes"`
	Completed   bool           `json:"completed,omitempty"`
	At          time.Time      `json:"at"`
}

// Policy decides which changes wake.
type Policy struct {
	// Noisy names fields whose changes are noisy. Every other field is substantive.
	Noisy []string `json:"noisy"`
	// Ignore drops list items before fingerprinting, so they never count as change.
	Ignore []Filter `json:"ignore"`
	// EmitInitial wakes on the first observation instead of silently taking a baseline.
	EmitInitial bool `json:"emit_initial"`
	// MaxNoisyWakes caps noisy-only wakes between substantive changes.
	MaxNoisyWakes int `json:"max_noisy_wakes"`
	// Cooldown is the minimum gap between noisy wakes.
	Cooldown time.Duration `json:"cooldown"`
	// EmitWhen, when set, must hold for a change to wake.
	EmitWhen Match `json:"emit_when,omitempty"`
	// SuppressWhen, when set and holding, stops a change from waking.
	SuppressWhen Match `json:"suppress_when,omitempty"`
	// AutoComplete, when set and holding, marks the subject completed.
	AutoComplete Match `json:"auto_complete,omitempty"`
}

// Filter drops items of the list field Field for which Match holds.
type Filter struct {
	Field string `json:"field"`
	Match Match  `json:"match"`
}

// Validate reports a malformed policy. Call it where a policy enters the system.
func (p Policy) Validate() error {
	if p.MaxNoisyWakes < 0 {
		return fmt.Errorf("max_noisy_wakes must be >= 0, got %d", p.MaxNoisyWakes)
	}
	if p.Cooldown < 0 {
		return fmt.Errorf("cooldown must be >= 0, got %s", p.Cooldown)
	}
	for i, f := range p.Ignore {
		if f.Field == "" || len(f.Match) == 0 {
			return fmt.Errorf("ignore[%d]: field and match are required", i)
		}
		if err := f.Match.Validate(); err != nil {
			return fmt.Errorf("ignore[%d]: %w", i, err)
		}
	}
	for name, m := range map[string]Match{"emit_when": p.EmitWhen, "suppress_when": p.SuppressWhen, "auto_complete": p.AutoComplete} {
		if err := m.Validate(); err != nil {
			return fmt.Errorf("%s: %w", name, err)
		}
	}
	return nil
}

// Evaluate folds the observation next into prev under policy p. It returns the
// snapshot to store and at most one transition to deliver. Evaluating the same
// observation twice returns prev unchanged and no transition.
//
// Predicates (EmitWhen, SuppressWhen, AutoComplete) see the new fields, plus
// the previous fields under "prev".
func Evaluate(prev Snapshot, next Observation, p Policy, now time.Time) (Snapshot, []Transition) {
	if prev.Completed {
		return prev, nil
	}
	fields := p.filter(next)
	fp := Fingerprint(fields)
	if fp == prev.Fingerprint {
		return prev, nil
	}

	snap := Snapshot{Fields: fields, Fingerprint: fp, NoisyWakes: prev.NoisyWakes, LastNoisyWake: prev.LastNoisyWake}
	env := predicateEnv(fields, prev.Fields)
	snap.Completed = len(p.AutoComplete) > 0 && p.AutoComplete.Holds(env)

	var kind Kind
	var changed []string
	var wake bool
	switch {
	case prev.Fingerprint == "":
		kind, wake = Initial, p.EmitInitial
	default:
		changed = changedFields(prev.Fields, fields)
		if slices.ContainsFunc(changed, func(name string) bool { return !slices.Contains(p.Noisy, name) }) {
			kind, wake = Substantive, true
			snap.NoisyWakes = 0
		} else {
			kind = Noisy
			cooled := p.Cooldown == 0 || prev.LastNoisyWake.IsZero() || now.Sub(prev.LastNoisyWake) >= p.Cooldown
			wake = snap.NoisyWakes < p.MaxNoisyWakes && cooled
		}
	}
	wake = wake && p.allows(env)
	if !wake {
		return snap, nil
	}
	if kind == Noisy {
		snap.NoisyWakes++
		snap.LastNoisyWake = now
	}

	t := Transition{
		Kind:        kind,
		Changed:     changed,
		State:       fields,
		Fingerprint: fp,
		NoisyWakes:  snap.NoisyWakes,
		Completed:   snap.Completed,
		At:          now,
	}
	if len(changed) > 0 {
		t.Before = make(map[string]any, len(changed))
		for _, name := range changed {
			if v, ok := prev.Fields[name]; ok {
				t.Before[name] = v
			}
		}
	}
	return snap, []Transition{t}
}

func (p Policy) allows(env map[string]any) bool {
	if len(p.EmitWhen) > 0 && !p.EmitWhen.Holds(env) {
		return false
	}
	return len(p.SuppressWhen) == 0 || !p.SuppressWhen.Holds(env)
}

// filter returns the observation with ignored list items removed. It never
// mutates next.
func (p Policy) filter(next Observation) map[string]any {
	out := make(map[string]any, len(next))
	for k, v := range next {
		out[k] = v
	}
	for _, f := range p.Ignore {
		items, ok := out[f.Field].([]any)
		if !ok {
			continue
		}
		kept := make([]any, 0, len(items))
		for _, item := range items {
			if !f.Match.Holds(item) {
				kept = append(kept, item)
			}
		}
		out[f.Field] = kept
	}
	return out
}

func predicateEnv(fields, prev map[string]any) map[string]any {
	env := make(map[string]any, len(fields)+1)
	for k, v := range fields {
		env[k] = v
	}
	env["prev"] = prev
	return env
}

// changedFields lists, sorted, the fields whose canonical values differ. A
// missing field differs from any present one.
func changedFields(a, b map[string]any) []string {
	var out []string
	for k, av := range a {
		bv, ok := b[k]
		if !ok || !equal(av, bv) {
			out = append(out, k)
		}
	}
	for k := range b {
		if _, ok := a[k]; !ok {
			out = append(out, k)
		}
	}
	slices.Sort(out)
	return out
}

func equal(a, b any) bool {
	return string(mustCanonical(a)) == string(mustCanonical(b))
}

// Fingerprint is the hex SHA-256 of the canonical JSON of v.
func Fingerprint(v any) string {
	sum := sha256.Sum256(mustCanonical(v))
	return hex.EncodeToString(sum[:])
}
